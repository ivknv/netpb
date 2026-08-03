package replay

import (
	"context"
	"fmt"
	"log/slog"
	"sync"
	"sync/atomic"

	"github.com/ivknv/netpb/pkg/database"
	"github.com/ivknv/netpb/pkg/types"
)

type streamRouter struct {
	mutex               sync.Mutex
	lastStreamReplayID  atomic.Int64
	streamEntries       map[types.StreamID]*streamEntry
	streamReplayEntries map[types.StreamReplayID]*streamReplayEntry

	minSequenceNumber atomic.Int64
	streamClaimCache  *streamClaimCache

	ctx    context.Context
	logger *slog.Logger

	dispatcher *replayDispatcher
}

func newStreamRouter(
	ctx context.Context,
	logger *slog.Logger,
	claimCache *streamClaimCache,
) *streamRouter {
	return &streamRouter{
		streamEntries:       make(map[types.StreamID]*streamEntry),
		streamReplayEntries: make(map[types.StreamReplayID]*streamReplayEntry),
		streamClaimCache:    claimCache,
		ctx:                 ctx,
		logger:              logger,
	}
}

func (r *streamRouter) AllocateStreamReplayID() types.StreamReplayID {
	return types.StreamReplayID(r.lastStreamReplayID.Add(1))
}

func (r *streamRouter) AddStreamReplay(streamReplay *StreamReplay) {
	entry := &streamReplayEntry{
		streamReplay: streamReplay,
		resetCh:      make(chan struct{}, 1),
	}

	r.mutex.Lock()
	defer r.mutex.Unlock()

	r.streamReplayEntries[streamReplay.StreamReplayID()] = entry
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
	// when attempting to claim an already deleted stream. Without this, we
	// could end up recreating a previously deleted chunk stream that would
	// never receive any chunks.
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

	streamEntry := r.getOrCreateStreamEntryUnsafe(streamID)
	if streamEntry.claimRedirect != 0 {
		r.logger.Debug(
			"Claim redirect detected",
			"streamReplayID", streamReplayID,
			"redirectedStreamID", streamEntry.claimRedirect,
			"streamID", streamID,
			"sender", chunk.Sender,
			"receiver", chunk.Receiver,
		)

		streamID = streamEntry.claimRedirect
		streamEntry = r.getOrCreateStreamEntryUnsafe(streamID)
	}

	if streamEntry.owner != 0 {
		r.logger.Debug(
			"Stream is already claimed",
			"streamID", streamID,
			"streamReplayID", streamReplayID,
			"ownerStreamReplayID", streamEntry.owner,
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

	streamReplayEntry := r.streamReplayEntries[streamReplayID]
	streamReplayEntry.streamID = streamID
	streamEntry.owner = streamReplayID

	r.streamClaimCache.IncreaseLastClaimedID(signature, streamID)

	return nil
}

func (r *streamRouter) RerouteStream(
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

	r.mutex.Lock()
	defer r.mutex.Unlock()

	replayEntry := r.streamReplayEntries[streamReplayID]
	oldStreamID := replayEntry.streamID
	newStreamID := chunk.StreamID

	if oldStreamID == chunk.StreamID {
		return errClaimConflict
	}

	oldStreamEntry := r.getStreamEntryUnsafe(oldStreamID)
	newStreamEntry := r.getOrCreateStreamEntryUnsafe(newStreamID)

	if newStreamEntry.currentSequenceNumber > chunk.SequenceNumber {
		// The new stream has already moved further than required, cannot swap
		return errClaimConflict
	}

	otherStreamReplayID := newStreamEntry.owner
	otherReplayEntry := r.streamReplayEntries[otherStreamReplayID]

	// 1) Swap stream IDs for the two replay entries
	replayEntry.streamID = newStreamID

	if otherReplayEntry != nil {
		otherReplayEntry.streamID = oldStreamID
	} else {
		// The other replay entry does not exist yet, redirect at the future
		// claim stage instead
		newStreamEntry.claimRedirect = oldStreamID
	}

	// 2) Swap the associated owner IDs for the stream entries
	oldStreamEntry.owner = otherStreamReplayID
	newStreamEntry.owner = streamReplayID

	// 3) Wake up the streams so they stop waiting for the chunk and change the channel
	select {
	case replayEntry.resetCh <- struct{}{}:
	default:
	}

	if otherReplayEntry != nil {
		select {
		case otherReplayEntry.resetCh <- struct{}{}:
		default:
		}
	}

	return nil
}

func (r *streamRouter) SendChunk(chunk database.Chunk) error {
	r.logger.Debug("Sending chunk", "StreamID", chunk.StreamID, "SequenceNumber", chunk.SequenceNumber)

	var entry *streamEntry
	func() {
		r.mutex.Lock()
		defer r.mutex.Unlock()

		entry = r.getOrCreateStreamEntryUnsafe(chunk.StreamID)
		entry.currentSequenceNumber = max(entry.currentSequenceNumber, chunk.SequenceNumber)
	}()

	select {
	case entry.chunkCh <- chunk:
		r.logger.Debug("Chunk delivered", "StreamID", chunk.StreamID, "SequenceNumber", chunk.SequenceNumber)
	case <-r.ctx.Done():
		return context.Cause(r.ctx)
	}

	return nil
}

func (r *streamRouter) RecvChunk(streamReplayID types.StreamReplayID, msgNumber int64, chunkNumber int64) (*database.Chunk, error) {
	for {
		var entry *streamEntry
		var streamID types.StreamID
		var chunkCh chan database.Chunk
		var resetCh chan struct{}

		func() {
			r.mutex.Lock()
			defer r.mutex.Unlock()

			if replayEntry := r.streamReplayEntries[streamReplayID]; replayEntry != nil {
				streamID = replayEntry.streamID
				resetCh = replayEntry.resetCh
			}

			entry = r.getStreamEntryUnsafe(streamID)

			if entry != nil {
				chunkCh = entry.chunkCh

				lastMsgNumber := entry.lastReceivedMsgNumber
				lastChunkNumber := entry.lastReceivedChunkNumber

				if lastMsgNumber > msgNumber || (lastMsgNumber == msgNumber && lastChunkNumber >= chunkNumber) {
					r.dispatcher.ReplayStream(streamID, msgNumber, chunkNumber)
				}
			}
		}()

		innerLoop:
		for {
			r.logger.Debug(
				"RecvChunk() iteration",
				"streamReplayID", streamReplayID,
				"streamID", streamID,
				"msgNumber", msgNumber,
				"chunkNumber", chunkNumber,
			)

			if entry == nil {
				return nil, nil
			}

			if streamID == 0 {
				panic(fmt.Errorf("No stream claimed for streamReplayID=%d", streamReplayID))
			}

			select {
			case chunk := <-chunkCh:
				func() {
					r.mutex.Lock()
					defer r.mutex.Unlock()

					if entry.lastReceivedMsgNumber > chunk.MsgNumber {
						return
					}

					if entry.lastReceivedMsgNumber == chunk.MsgNumber && entry.lastReceivedChunkNumber >= chunk.ChunkNumber {
						return
					}

					entry.lastReceivedMsgNumber = chunk.MsgNumber
					entry.lastReceivedChunkNumber = chunk.ChunkNumber
				}()

				if chunk.MsgNumber < msgNumber || chunk.MsgNumber == msgNumber && chunk.ChunkNumber < chunkNumber {
					r.logger.Debug(
						"Skipping chunk",
						"SequenceNumber", chunk.SequenceNumber,
						"MsgNumber", chunk.MsgNumber,
						"ChunkNumber", chunk.ChunkNumber,
						"desiredMsgNumber", msgNumber,
						"desiredChunkNumber", chunkNumber,
					)

					if err := r.dispatcher.AckChunk(chunk.SequenceNumber); err != nil {
						return nil, err
					}

					continue
				}

				return &chunk, nil
			case <-r.ctx.Done():
				err := context.Cause(r.ctx)
				if err != nil && err != context.Canceled {
					return nil, err
				}

				return nil, nil
			case <-resetCh:
				// This happens when [streamRouter.RerouteStream] is called
				break innerLoop
			}
		}
	}
}

// Retrieve a [StreamReplay] instance that was previously created with
// [ReplaySession.BeginStream]. If there's no active instance with the
// specified ID, returns nil.
func (r *streamRouter) GetStreamReplay(streamReplayID types.StreamReplayID) *StreamReplay {
	r.mutex.Lock()
	defer r.mutex.Unlock()

	if entry := r.streamReplayEntries[streamReplayID]; entry != nil {
		return entry.streamReplay
	}

	return nil
}

func (r *streamRouter) CleanupStreams() {
	r.logger.Debug("Cleaning up streams")

	r.mutex.Lock()
	defer r.mutex.Unlock()

	for streamID := range r.streamEntries {
		delete(r.streamEntries, streamID)
	}
}

func (r *streamRouter) CleanupStreamReplays() {
	r.logger.Debug("Cleaning up stream replays")

	for {
		streamReplays := make([]*StreamReplay, 0)

		func() {
			r.mutex.Lock()
			defer r.mutex.Unlock()

			for _, replayEntry := range r.streamReplayEntries {
				streamReplays = append(streamReplays, replayEntry.streamReplay)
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

func (r *streamRouter) DeleteStream(streamID types.StreamID) {
	r.mutex.Lock()
	defer r.mutex.Unlock()

	delete(r.streamEntries, streamID)

	r.logger.Debug("Deleted stream", "StreamID", streamID)
}

func (r *streamRouter) DeleteStreamReplay(streamReplayID types.StreamReplayID) {
	r.mutex.Lock()
	defer r.mutex.Unlock()

	delete(r.streamReplayEntries, streamReplayID)
}

func (r *streamRouter) SetMinSequenceNumber(minSequenceNumber types.SequenceNumber) {
	r.minSequenceNumber.Store(int64(minSequenceNumber))
}

func (r *streamRouter) getStreamEntryUnsafe(streamID types.StreamID) *streamEntry {
	return r.streamEntries[streamID]
}

func (r *streamRouter) getOrCreateStreamEntryUnsafe(streamID types.StreamID) *streamEntry {
	entry, ok := r.streamEntries[streamID]
	if !ok {
		r.logger.Debug("Creating stream entry", "streamID", streamID)
		entry = &streamEntry{chunkCh: make(chan database.Chunk), lastReceivedMsgNumber: -1}
		r.streamEntries[streamID] = entry
	}

	return entry
}

type streamEntry struct {
	chunkCh               chan database.Chunk
	owner                 types.StreamReplayID
	claimRedirect         types.StreamID
	currentSequenceNumber types.SequenceNumber
	lastReceivedMsgNumber int64
	lastReceivedChunkNumber int64
}

type streamReplayEntry struct {
	streamID     types.StreamID
	streamReplay *StreamReplay
	resetCh      chan struct{}
}
