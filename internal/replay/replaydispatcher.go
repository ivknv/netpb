package replay

import (
	"context"
	"fmt"
	"log/slog"
	"runtime/debug"
	"sync"
	"sync/atomic"

	"github.com/ivknv/netpb/internal/replay/stalldeadline"
	"github.com/ivknv/netpb/pkg/types"
)

type replayDispatcher struct {
	router        *streamRouter
	queries       *replayQueries
	stallDeadline *stalldeadline.StallDeadline

	done           atomic.Bool
	sequenceNumber atomic.Int64
	lastAck        atomic.Int64
	chunkCount     int64

	ctx    context.Context
	cancel context.CancelCauseFunc
	logger *slog.Logger

	// Channel used for confirming that the dispatched chunks have been fully
	// processed
	ackCh chan types.SequenceNumber

	wg sync.WaitGroup
}

func newReplayDispatcher(
	ctx context.Context,
	cancel context.CancelCauseFunc,
	logger *slog.Logger,
	router *streamRouter,
	queries *replayQueries,
	stallDeadline *stalldeadline.StallDeadline,
) *replayDispatcher {
	return &replayDispatcher{
		ctx:           ctx,
		cancel:        cancel,
		logger:        logger,
		router:        router,
		queries:       queries,
		ackCh:         make(chan types.SequenceNumber),
		stallDeadline: stallDeadline,
	}
}

// Get sequence number of the last chunk that was retrieved from the database.
// This value gets updated every time the dispatch loop progresses.
func (d *replayDispatcher) SequenceNumber() types.SequenceNumber {
	return types.SequenceNumber(d.sequenceNumber.Load())
}

func (d *replayDispatcher) StallDeadline() *stalldeadline.StallDeadline {
	return d.stallDeadline
}

// AckChunk acknowledges that a chunk has been processed
func (d *replayDispatcher) AckChunk(sequenceNumber types.SequenceNumber) error {
	for {
		lastAck := d.lastAck.Load()
		if sequenceNumber <= types.SequenceNumber(lastAck) {
			return nil
		}

		if d.lastAck.CompareAndSwap(lastAck, int64(sequenceNumber)) {
			break
		}
	}

	select {
	case d.ackCh <- sequenceNumber:
		if int64(sequenceNumber) >= d.chunkCount {
			d.setDone()
		}

		return nil
	case <-d.ctx.Done():
		return context.Cause(d.ctx)
	}
}

func (d *replayDispatcher) DispatchLoop() {
	// This is the heart of the whole replay session.
	// Here we distribute chunks in a strict order of the recorded playbook to
	// consumers using many channels.

	defer func() {
		if err := recover(); err != nil {
			d.logger.Error("Panic in the dispatch loop", "err", err, "stack", debug.Stack())
			d.cancel(fmt.Errorf("panic: %v\n%s", err, debug.Stack()))
		}

		if d.ctx.Err() != nil && context.Cause(d.ctx) != context.Canceled {
			d.logger.Error("Context error", "cause", context.Cause(d.ctx))
		}

		d.stallDeadline.Stop()
		d.router.CleanupStreams()
		d.cancel(nil)

		d.logger.Debug("Waiting for background goroutines to finish")
		d.wg.Wait()

		d.logger.Info("Dispatch loop exited")
	}()

	chunkCount, err := d.queries.GetChunkCount()
	if err != nil {
		d.cancel(err)
		return
	}

	d.chunkCount = chunkCount

	chunkCh, err := d.queries.GetAllChunks()
	if err != nil {
		d.cancel(err)
		return
	}

	for {
		select {
		case <-d.ctx.Done():
			d.logger.Info("Dispatch loop: context canceled", "cause", context.Cause(d.ctx))
			return
		case chunkOrError, ok := <-chunkCh:
			if !ok {
				return
			} else if chunkOrError.Err != nil {
				d.cancel(chunkOrError.Err)
				return
			}

			chunk := chunkOrError.Chunk

			d.logger.Debug(
				"Next chunk",
				"SequenceNumber", chunk.SequenceNumber,
				"StreamID", chunk.StreamID,
				"MsgID", chunk.MsgID,
				"ChunkNumber", chunk.ChunkNumber,
				"Sender", chunk.Sender,
				"Receiver", chunk.Receiver,
			)

			d.sequenceNumber.Store(int64(chunk.SequenceNumber))

			// We reset the stall deadline every time there's progress in
			// the replay session (every time there's chunk message). This
			// works for both send and receive directions, since they both
			// involve reading from the chunk channel.
			d.stallDeadline.Heartbeat()

			if err := d.router.SendChunk(*chunk); err != nil {
				// Context was canceled
				return
			}

			d.queries.SetMinSequenceNumber(chunk.SequenceNumber + 1)
			d.router.SetMinSequenceNumber(chunk.SequenceNumber + 1)
			d.logger.Debug("Waiting for ACK", "sequenceNumber", chunk.SequenceNumber)

			select {
			case ackSeqNum := <-d.ackCh:
				d.logger.Debug("ACK", "sequenceNumber", ackSeqNum)

				if ackSeqNum != chunk.SequenceNumber {
					d.cancel(
						fmt.Errorf(
							"replay dispatch loop: got ACK for the wrong sequence number (expected %d, got %d)",
							chunk.SequenceNumber,
							ackSeqNum,
						),
					)
					return
				}
			case <-d.ctx.Done():
				return
			}

			if chunk.EndOfStream {
				d.router.DeleteStream(chunk.StreamID)
			}
		}
	}
}

func (d *replayDispatcher) ReplayStream(streamID types.StreamID, maxMsgNumber int64, maxChunkNumber int64) {
	d.logger.Debug(
		"Replaying stream",
		"streamID", streamID,
		"maxMsgNumber", maxMsgNumber,
		"maxChunkNumber", maxChunkNumber,
	)

	d.wg.Go(func() {
		ctx, cancel := context.WithCancel(d.ctx)
		defer cancel()

		chunks, err := d.queries.GetStreamChunks(ctx, streamID)
		if err != nil {
			d.cancel(fmt.Errorf("replayDispatcher.ReplayStream(): %w", err))
			return
		}

		for chunkOrError := range chunks {
			if chunkOrError.Err != nil {
				d.cancel(fmt.Errorf("replayDispatcher.ReplayStream(): %w", chunkOrError.Err))
				return
			}

			chunk := chunkOrError.Chunk

			if chunk.MsgNumber > maxMsgNumber {
				break
			}

			if chunk.MsgNumber == maxMsgNumber && chunk.ChunkNumber > maxChunkNumber {
				break
			}

			if err := d.router.SendChunk(*chunk); err != nil {
				d.cancel(fmt.Errorf("replayDispatcher.ReplayStream(): %w", err))
				return
			}
		}
	})
}

func (d *replayDispatcher) IsDone() bool {
	return d.done.Load()
}

func (d *replayDispatcher) setDone() {
	d.done.Store(true)
	d.logger.Info("Replay session is done")
}
