package replay

import (
	"context"
	"log/slog"
	"sync"
	"sync/atomic"

	"github.com/ivknv/netpb/pkg/database"
)

type streamRouter struct {
	mutex              sync.Mutex
	lastStreamReplayID atomic.Int64
	chunkSources       map[int64]*streamReplayChunkSource
	streamReplays      map[int64]*StreamReplay

	minSequenceNumber atomic.Int64

	// Mapping of stream replay ID -> stream ID
	routingTable map[int64]int64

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
		chunkSources:     make(map[int64]*streamReplayChunkSource),
		streamReplays:    make(map[int64]*StreamReplay),
		routingTable:     make(map[int64]int64),
		streamClaimCache: claimCache,
		ctx:              ctx,
		logger:           logger,
	}
}

func (r *streamRouter) AllocateStreamReplayID() int64 {
	return r.lastStreamReplayID.Add(1)
}

func (r *streamRouter) AddStreamReplay(streamReplay *StreamReplay) *StreamReplay {
	r.mutex.Lock()
	defer r.mutex.Unlock()

	r.streamReplays[streamReplay.StreamReplayID()] = streamReplay

	return streamReplay
}

func (r *streamRouter) GetLastClaimedID(signature any) int64 {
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
func (r *streamRouter) ClaimStream(streamReplayID int64, signature any, chunk *database.Chunk) bool {
	r.mutex.Lock()
	defer r.mutex.Unlock()

	r.logger.Debug(
		"Attempting to claim stream",
		"streamID", chunk.StreamID,
		"sender", chunk.Sender,
		"receiver", chunk.Receiver,
	)

	// This guard protects against a race condition that could otherwise occur
	// when attempting to claim an already stream. Without this, we could end
	// up recreating a previously closed chunk source that would never receive
	// any chunks.
	minSequenceNumber := r.minSequenceNumber.Load()
	if minSequenceNumber > chunk.SequenceNumber {
		r.logger.Debug(
			"Stream was/is being processed",
			"minSequenceNumber", minSequenceNumber,
			"sequenceNumber", chunk.SequenceNumber,
			"streamID", chunk.StreamID,
			"sender", chunk.Sender,
			"receiver", chunk.Receiver,
		)	
		return false
	}

	chunkSource := r.getChunkSourceUnsafe(chunk.StreamID)

	if chunkSource.IsInUse() {
		r.logger.Debug(
			"Stream is already claimed",
			"streamID", chunk.StreamID,
			"sender", chunk.Sender,
			"receiver", chunk.Receiver,
		)
		return false
	}

	r.logger.Debug(
		"Successfully claimed stream",
		"streamID", chunk.StreamID,
		"sender", chunk.Sender,
		"receiver", chunk.Receiver,
	)

	chunkSource.setInUse()

	r.routingTable[streamReplayID] = chunk.StreamID
	r.streamClaimCache.IncreaseLastClaimedID(signature, chunk.StreamID)

	return true
}

func (r *streamRouter) SendChunk(chunk database.Chunk) error {
	var chunkSource *streamReplayChunkSource
	func() {
		r.mutex.Lock()
		defer r.mutex.Unlock()

		chunkSource = r.getChunkSourceUnsafe(chunk.StreamID)
	}()

	select {
	case chunkSource.ChunkChannel() <- chunk:
	case <-r.ctx.Done():
		return context.Cause(r.ctx)
	}

	return nil
}

func (r *streamRouter) RecvChunk(streamReplayID int64) (*database.Chunk, error) {
	var streamID int64
	var chunkSource *streamReplayChunkSource

	func() {
		r.mutex.Lock()
		defer r.mutex.Unlock()

		streamID = r.routingTable[streamReplayID]
		chunkSource = r.getChunkSourceUnsafe(streamID)
	}()

	return chunkSource.GetNextChunk()
}

// Retrieve a [StreamReplay] instance that was previously created with
// [ReplaySession.BeginStream]. If there's no active instance with the
// specified ID, returns nil.
func (r *streamRouter) GetStreamReplay(streamReplayID int64) *StreamReplay {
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

func (r *streamRouter) CloseAndDeleteChunkSource(streamID int64) {
	r.mutex.Lock()
	defer r.mutex.Unlock()

	r.chunkSources[streamID].Close()
	delete(r.chunkSources, streamID)

	r.logger.Debug("Closed stream", "StreamID", streamID)
}

func (r *streamRouter) DeleteStreamReplay(streamReplayID int64) {
	r.mutex.Lock()
	defer r.mutex.Unlock()

	delete(r.streamReplays, streamReplayID)
	delete(r.routingTable, streamReplayID)
}

func (r *streamRouter) SetMinSequenceNumber(minSequenceNumber int64) {
	r.minSequenceNumber.Store(minSequenceNumber)
}

func (r *streamRouter) getChunkSourceUnsafe(streamID int64) *streamReplayChunkSource {
	stream, ok := r.chunkSources[streamID]
	if !ok {
		stream = newStreamReplayChunkSource(r.ctx)
		r.chunkSources[streamID] = stream
	}

	return stream
}
