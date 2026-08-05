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
	streamEntries       map[types.StreamID]*streamRouterEntry
	streamReplayEntries map[types.StreamReplayID]*streamReplayRouterEntry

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
		streamEntries:       make(map[types.StreamID]*streamRouterEntry),
		streamReplayEntries: make(map[types.StreamReplayID]*streamReplayRouterEntry),
		streamClaimCache:    claimCache,
		ctx:                 ctx,
		logger:              logger,
	}
}

func (r *streamRouter) AllocateStreamReplayID() types.StreamReplayID {
	return types.StreamReplayID(r.lastStreamReplayID.Add(1))
}

func (r *streamRouter) AddStreamReplay(streamReplay *StreamReplay) {
	entry := &streamReplayRouterEntry{
		streamReplay:          streamReplay,
		resetCh:               make(chan struct{}, 1),
		lastVerifiedMsgNumber: -1,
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
	currentStreamID types.StreamID,
	chunk *database.Chunk,
) error {
	if chunk.SequenceNumber < types.SequenceNumber(r.minSequenceNumber.Load()) {
		return errRerouteStaleSequenceNumber
	}

	r.mutex.Lock()
	defer r.mutex.Unlock()

	replayEntry := r.streamReplayEntries[streamReplayID]
	oldStreamID := replayEntry.streamID
	newStreamID := chunk.StreamID

	if oldStreamID == chunk.StreamID {
		return nil
	}

	if oldStreamID != currentStreamID {
		// Another reroute already happened
		return errStaleReroute
	}

	oldStreamEntry := r.getStreamEntryUnsafe(oldStreamID)
	newStreamEntry := r.getOrCreateStreamEntryUnsafe(newStreamID)

	// Check if the new stream has already moved further than required
	if newStreamEntry.lastVerifiedMsgNumber > chunk.MsgNumber {
		return errRerouteConflict
	} else if newStreamEntry.lastVerifiedMsgNumber == chunk.MsgNumber && newStreamEntry.lastReceivedChunkNumber >= chunk.ChunkNumber {
		return errRerouteConflict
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

	// 3) Update last verified chunk info for both streams
	if otherReplayEntry != nil {
		oldStreamEntry.lastVerifiedMsgNumber = otherReplayEntry.lastVerifiedMsgNumber
		oldStreamEntry.lastVerifiedChunkNumber = otherReplayEntry.lastVerifiedChunkNumber
	}

	newStreamEntry.lastVerifiedMsgNumber = replayEntry.lastVerifiedMsgNumber
	newStreamEntry.lastVerifiedChunkNumber = replayEntry.lastVerifiedChunkNumber

	// 4) Wake up the streams so they stop waiting for the chunk and change the channel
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

	var entry *streamRouterEntry
	func() {
		r.mutex.Lock()
		defer r.mutex.Unlock()

		entry = r.getOrCreateStreamEntryUnsafe(chunk.StreamID)
	}()

	select {
	case entry.chunkCh <- chunk:
		r.logger.Debug("Chunk delivered", "StreamID", chunk.StreamID, "SequenceNumber", chunk.SequenceNumber)
	case <-r.ctx.Done():
		return context.Cause(r.ctx)
	}

	return nil
}

func (r *streamRouter) RecvChunk(
	streamReplayID types.StreamReplayID,
	msgNumber int64,
	chunkNumber int64,
	verifyChunk func(chunk *database.Chunk) bool,
) (*database.Chunk, bool, error) {
	for {
		var streamEntry *streamRouterEntry
		var replayEntry *streamReplayRouterEntry
		var streamID types.StreamID
		var chunkCh chan database.Chunk
		var resetCh chan struct{}

		func() {
			r.mutex.Lock()
			defer r.mutex.Unlock()

			replayEntry = r.streamReplayEntries[streamReplayID]
			if replayEntry != nil {
				streamID = replayEntry.streamID
				resetCh = replayEntry.resetCh
			}

			streamEntry = r.getStreamEntryUnsafe(streamID)

			if streamEntry != nil {
				chunkCh = streamEntry.chunkCh

				lastMsgNumber := streamEntry.lastReceivedMsgNumber
				lastChunkNumber := streamEntry.lastReceivedChunkNumber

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

			if streamEntry == nil {
				return nil, verifyChunk(nil), nil
			}

			if streamID == 0 {
				panic(fmt.Errorf("No stream claimed for streamReplayID=%d", streamReplayID))
			}

			select {
			case chunk := <-chunkCh:
				var isTargetChunk bool
				var isCorrectChunk bool
				var ownerChanged bool

				func() {
					r.mutex.Lock()
					defer r.mutex.Unlock()

					if chunk.MsgNumber >= streamEntry.lastReceivedMsgNumber {
						if chunk.MsgNumber > streamEntry.lastReceivedMsgNumber || chunk.ChunkNumber > streamEntry.lastReceivedChunkNumber {
							streamEntry.lastReceivedMsgNumber = chunk.MsgNumber
							streamEntry.lastReceivedChunkNumber = chunk.ChunkNumber
						}
					}

					if streamEntry.owner != streamReplayID {
						ownerChanged = true
						return
					}

					if chunk.MsgNumber < msgNumber {
						return
					}

					if chunk.MsgNumber == msgNumber && chunk.ChunkNumber < chunkNumber {
						return
					}

					isTargetChunk = true

					isCorrectChunk = verifyChunk(&chunk)
					if isCorrectChunk {
						replayEntry.lastVerifiedMsgNumber = chunk.MsgNumber
						replayEntry.lastVerifiedChunkNumber = chunk.ChunkNumber

						streamEntry.lastVerifiedMsgNumber = chunk.MsgNumber
						streamEntry.lastVerifiedChunkNumber = chunk.ChunkNumber
					}
				}()

				if ownerChanged {
					// Stream was switched while we were waiting for the chunk
					break innerLoop
				}

				if isTargetChunk {
					return &chunk, isCorrectChunk, nil
				}

				r.logger.Debug(
					"Skipping chunk",
					"SequenceNumber", chunk.SequenceNumber,
					"MsgNumber", chunk.MsgNumber,
					"ChunkNumber", chunk.ChunkNumber,
					"desiredMsgNumber", msgNumber,
					"desiredChunkNumber", chunkNumber,
				)

				if err := r.dispatcher.AckChunk(chunk.SequenceNumber); err != nil {
					return nil, false, err
				}
			case <-r.ctx.Done():
				err := context.Cause(r.ctx)
				if err != nil && err != context.Canceled {
					return nil, false, err
				}

				return nil, false, nil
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

func (r *streamRouter) getStreamEntryUnsafe(streamID types.StreamID) *streamRouterEntry {
	return r.streamEntries[streamID]
}

func (r *streamRouter) getOrCreateStreamEntryUnsafe(streamID types.StreamID) *streamRouterEntry {
	entry, ok := r.streamEntries[streamID]
	if !ok {
		r.logger.Debug("Creating stream entry", "streamID", streamID)
		entry = &streamRouterEntry{
			chunkCh:               make(chan database.Chunk),
			lastReceivedMsgNumber: -1,
			lastVerifiedMsgNumber: -1,
		}
		r.streamEntries[streamID] = entry
	}

	return entry
}

type streamRouterEntry struct {
	chunkCh                 chan database.Chunk
	owner                   types.StreamReplayID
	claimRedirect           types.StreamID
	lastReceivedMsgNumber   int64
	lastReceivedChunkNumber int64

	lastVerifiedMsgNumber   int64
	lastVerifiedChunkNumber int64
}

type streamReplayRouterEntry struct {
	streamID     types.StreamID
	streamReplay *StreamReplay
	resetCh      chan struct{}

	lastVerifiedMsgNumber   int64
	lastVerifiedChunkNumber int64
}
