package replay

import (
	"context"
	"fmt"
	"log/slog"
	"sync"
	"sync/atomic"

	"github.com/ivknv/netpb/pkg/types"
	"github.com/ivknv/netpb/pkg/database"
)

type streamRouter struct {
	mutex              sync.Mutex
	lastStreamReplayID atomic.Int64
	chunkSources       map[types.StreamID]*streamReplayChunkSource
	streamReplays      map[types.StreamReplayID]*StreamReplay

	minSequenceNumber atomic.Int64

	// Mapping of stream replay ID -> stream ID
	routingTable map[types.StreamReplayID]types.StreamID
	claimRedirects map[types.StreamID]types.StreamID

	streamClaimCache *streamClaimCache

	ctx    context.Context
	logger *slog.Logger
}

func newStreamRouter(
	ctx context.Context,
	logger *slog.Logger,
	claimCache *streamClaimCache,
) *streamRouter {
	return &streamRouter{
		chunkSources:     make(map[types.StreamID]*streamReplayChunkSource),
		streamReplays:    make(map[types.StreamReplayID]*StreamReplay),
		routingTable:     make(map[types.StreamReplayID]types.StreamID),
		claimRedirects:   make(map[types.StreamID]types.StreamID),
		streamClaimCache: claimCache,
		ctx:              ctx,
		logger:           logger,
	}
}

func (r *streamRouter) AllocateStreamReplayID() types.StreamReplayID {
	return types.StreamReplayID(r.lastStreamReplayID.Add(1))
}

func (r *streamRouter) AddStreamReplay(streamReplay *StreamReplay) *StreamReplay {
	r.mutex.Lock()
	defer r.mutex.Unlock()

	r.streamReplays[streamReplay.StreamReplayID()] = streamReplay

	return streamReplay
}

func (r *streamRouter) GetLastClaimedID(signature any) types.StreamID {
	return r.streamClaimCache.GetLastClaimedID(signature)
}

// Claim a chunk channel for a stream associated with the passed chunk. Each
// stream's channel can be claimed only once. If successful, returns true. If
// the channel has already been claimed, returns false.
//
// The signature is used for keeping track of the last claimed stream ID
// per signature. This is used for reducing the number of database queries due
// to claim loop retries in [StreamReplay]. It must be one of
// [database.ContentSignature], [database.DirectionSignature], or
// [database.PeerSignature].
func (r *streamRouter) ClaimStream(streamReplayID types.StreamReplayID, signature any, chunk *database.Chunk) error {
	r.mutex.Lock()
	defer r.mutex.Unlock()

	streamID := chunk.StreamID

	r.logger.Debug(
		"Attempting to claim stream",
		"streamReplayID", streamReplayID,
		"streamID", streamID,
		"sender", chunk.Sender,
		"receiver", chunk.Receiver,
	)

	// This guard protects against a race condition that could otherwise occur
	// when attempting to claim an already stream. Without this, we could end
	// up recreating a previously closed chunk source that would never receive
	// any chunks.
	minSequenceNumber := types.SequenceNumber(r.minSequenceNumber.Load())
	if minSequenceNumber > chunk.SequenceNumber {
		r.logger.Debug(
			"Attempt to claim stream with a stale MinSequenceNumber",
			"streamReplayID", streamReplayID,
			"minSequenceNumber", minSequenceNumber,
			"sequenceNumber", chunk.SequenceNumber,
			"streamID", chunk.StreamID,
			"sender", chunk.Sender,
			"receiver", chunk.Receiver,
		)	
		return errClaimStaleSequenceNumber
	}

	if redirectedStreamID := r.claimRedirects[streamID]; redirectedStreamID != 0 {
		r.logger.Debug(
			"Claim redirect detected",
			"streamReplayID", streamReplayID,
			"redirectedStreamID", redirectedStreamID,
			"streamID", streamID,
			"sender", chunk.Sender,
			"receiver", chunk.Receiver,
		)

		streamID = redirectedStreamID
	}

	chunkSource := r.getOrCreateChunkSourceUnsafe(streamID)

	if chunkSource.StreamReplayID() != 0 {
		r.logger.Debug(
			"Stream is already claimed",
			"streamID", streamID,
			"streamReplayID", streamReplayID,
			"ownerStreamReplayID", chunkSource.StreamReplayID(),
			"sender", chunk.Sender,
			"receiver", chunk.Receiver,
		)
		return errClaimConflict
	}

	r.logger.Debug(
		"Successfully claimed stream",
		"streamReplayID", streamReplayID,
		"streamID", streamID,
		"sender", chunk.Sender,
		"receiver", chunk.Receiver,
	)

	chunkSource.setStreamReplayID(streamReplayID)

	r.routingTable[streamReplayID] = streamID
	r.streamClaimCache.IncreaseLastClaimedID(signature, streamID)

	return nil
}

func (r *streamRouter) RerouteStream(
	signature database.ContentSignature,
	streamReplayID types.StreamReplayID,
	chunk *database.Chunk,
) error {
	// Assumptions:
	// 1) Chunk flow is paused (because dispatch loop is awaiting an ACK at
	// this point).
	// 2) Other streams replays are also paused and do not have any data buffered.

	if chunk.SequenceNumber < types.SequenceNumber(r.minSequenceNumber.Load()) {
		return errClaimStaleSequenceNumber
	}

	var oldChunkSource *streamReplayChunkSource
	var newChunkSource *streamReplayChunkSource

	err := func() error {
		r.mutex.Lock()
		defer r.mutex.Unlock()

		oldStreamID := r.routingTable[streamReplayID]

		if oldStreamID == chunk.StreamID {
			return errClaimConflict
		}

		oldChunkSource = r.getChunkSourceUnsafe(oldStreamID)
		newChunkSource = r.getOrCreateChunkSourceUnsafe(chunk.StreamID)

		if newChunkSource != nil && newChunkSource.CurrentSequenceNumber() > chunk.SequenceNumber {
			// The new stream has already moved further than required, cannot swap
			return errClaimConflict
		}

		r.routingTable[streamReplayID] = chunk.StreamID

		var otherStreamReplayID types.StreamReplayID
		if newChunkSource != nil {
			otherStreamReplayID = newChunkSource.StreamReplayID()
		}

		if otherStreamReplayID != 0 {
			r.routingTable[otherStreamReplayID] = oldStreamID
		} else {
			r.claimRedirects[chunk.StreamID] = oldStreamID
		}

		oldChunkSource.setStreamReplayID(otherStreamReplayID)

		if newChunkSource != nil {
			newChunkSource.setStreamReplayID(streamReplayID)
		}

		return nil
	}()

	if err != nil {
		return err
	}

	r.streamClaimCache.IncreaseLastClaimedID(signature, chunk.StreamID)

	// Wake up the streams so they stop waiting for the chunk and change the channel
	if newChunkSource != nil {
		select {
		case newChunkSource.ResetChannel()<-struct{}{}:
		default:
		}
	}

	select {
	case oldChunkSource.ResetChannel()<-struct{}{}:
	default:
	}

	return nil
}

func (r *streamRouter) SendChunk(chunk database.Chunk) error {
	r.logger.Debug("Sending chunk", "StreamID", chunk.StreamID, "SequenceNumber", chunk.SequenceNumber)

	var chunkSource *streamReplayChunkSource
	func() {
		r.mutex.Lock()
		defer r.mutex.Unlock()

		chunkSource = r.getOrCreateChunkSourceUnsafe(chunk.StreamID)
	}()

	chunkSource.setCurrentSequenceNumber(chunk.SequenceNumber)

	select {
	case chunkSource.ChunkChannel() <- chunk:
	case <-r.ctx.Done():
		return context.Cause(r.ctx)
	}

	return nil
}

func (r *streamRouter) RecvChunk(streamReplayID types.StreamReplayID) (*database.Chunk, error) {
	var streamID types.StreamID
	var chunkSource *streamReplayChunkSource

	for {
		func() {
			r.mutex.Lock()
			defer r.mutex.Unlock()

			streamID = r.routingTable[streamReplayID]
			chunkSource = r.getChunkSourceUnsafe(streamID)
		}()

		r.logger.Debug(
			"RecvChunk() iteration",
			"streamReplayID", streamReplayID,
			"streamID", streamID,
		)

		if chunkSource == nil {
			return nil, nil
		}

		if streamID == 0 {
			panic(fmt.Errorf("No stream claimed for streamReplayID=%d", streamReplayID))
		}

		select {
		case chunk, ok := <-chunkSource.ChunkChannel():
			if !ok {
				err := context.Cause(r.ctx)
				if err != nil && err != context.Canceled {
					return nil, err
				}

				return nil, nil
			}

			return &chunk, nil
		case <-r.ctx.Done():
			err := context.Cause(r.ctx)
			if err != nil && err != context.Canceled {
				return nil, err
			}

			return nil, nil
		case _ = <-chunkSource.ResetChannel():
			// This can happens when [streamRouter.routingTable] changes,
			// causing the router get the new chunkSource.
		}
	}
}

// Retrieve a [StreamReplay] instance that was previously created with
// [ReplaySession.BeginStream]. If there's no active instance with the
// specified ID, returns nil.
func (r *streamRouter) GetStreamReplay(streamReplayID types.StreamReplayID) *StreamReplay {
	r.mutex.Lock()
	defer r.mutex.Unlock()

	return r.streamReplays[streamReplayID]
}

func (r *streamRouter) CleanupChunkSources() {
	r.logger.Debug("Cleaning up streams")

	r.mutex.Lock()
	defer r.mutex.Unlock()

	for streamID, chunkStream := range r.chunkSources {
		chunkStream.Close()
		delete(r.chunkSources, streamID)
	}
}

func (r *streamRouter) CleanupStreamReplays() {
	r.logger.Debug("Cleaning up stream replays")

	for {
		streamReplays := make([]*StreamReplay, 0)

		func() {
			r.mutex.Lock()
			defer r.mutex.Unlock()

			for _, streamReplay := range r.streamReplays {
				streamReplays = append(streamReplays, streamReplay)
			}
		}()

		for _, streamReplay := range streamReplays {
			_ = streamReplay.Close()
		}

		if len(streamReplays) == 0 {
			break
		}
	}
}

func (r *streamRouter) CloseAndDeleteChunkSource(streamID types.StreamID) {
	r.mutex.Lock()
	defer r.mutex.Unlock()

	r.chunkSources[streamID].Close()
	delete(r.chunkSources, streamID)
	delete(r.claimRedirects, streamID)

	r.logger.Debug("Closed stream", "StreamID", streamID)
}

func (r *streamRouter) DeleteStreamReplay(streamReplayID types.StreamReplayID) {
	r.mutex.Lock()
	defer r.mutex.Unlock()

	delete(r.streamReplays, streamReplayID)
	delete(r.routingTable, streamReplayID)
}

func (r *streamRouter) SetMinSequenceNumber(minSequenceNumber types.SequenceNumber) {
	r.minSequenceNumber.Store(int64(minSequenceNumber))
}

func (r *streamRouter) getChunkSourceUnsafe(streamID types.StreamID) *streamReplayChunkSource {
	stream := r.chunkSources[streamID]

	return stream
}

func (r *streamRouter) getOrCreateChunkSourceUnsafe(streamID types.StreamID) *streamReplayChunkSource {
	stream, ok := r.chunkSources[streamID]
	if !ok {
		stream = newStreamReplayChunkSource()
		r.chunkSources[streamID] = stream
	}

	return stream
}
