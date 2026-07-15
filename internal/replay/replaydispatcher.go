package replay

import (
	"context"
	"fmt"
	"log/slog"
	"runtime/debug"
	"sync/atomic"
)

type replayDispatcher struct {
	router   *streamRouter
	queries  *replayQueries
	stallDeadline *StallDeadline

	done           atomic.Bool
	sequenceNumber atomic.Int64
	chunkCount int64

	ctx      context.Context
	cancel   context.CancelCauseFunc
	logger   *slog.Logger

	// Channel used for confirming that the dispatched chunks have been fully
	// processed
	ackCh chan int64
}

func newReplayDispatcher(
	ctx context.Context,
	cancel context.CancelCauseFunc,
	logger *slog.Logger,
	router *streamRouter,
	queries *replayQueries,
	stallDeadline *StallDeadline,
) *replayDispatcher {
	return &replayDispatcher{
		ctx:           ctx,
		cancel:        cancel,
		logger:        logger,
		router:        router,
		queries:       queries,
		ackCh:         make(chan int64),
		stallDeadline: stallDeadline,
	}
}

// Get sequence number of the last chunk that was retrieved from the database.
// This value gets updated every time the dispatch loop progresses.
func (d *replayDispatcher) SequenceNumber() int64 {
	return d.sequenceNumber.Load()
}

func (d *replayDispatcher) StallDeadline() *StallDeadline {
	return d.stallDeadline
}

// AckChunk acknowledges that a chunk has been processed
func (d *replayDispatcher) AckChunk(sequenceNumber int64) error {
	select {
	case d.ackCh <- sequenceNumber:
		if sequenceNumber >= d.chunkCount {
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
		d.router.CleanupChunkSources()
		d.cancel(nil)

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

			d.logger.Debug(
				"Next chunk",
				"SequenceNumber", chunkOrError.Chunk.SequenceNumber,
				"StreamID", chunkOrError.Chunk.StreamID,
				"MsgID", chunkOrError.Chunk.MsgID,
				"ChunkNumber", chunkOrError.Chunk.ChunkNumber,
				"Sender", chunkOrError.Chunk.Sender,
				"Receiver", chunkOrError.Chunk.Receiver,
			)

			d.sequenceNumber.Store(chunkOrError.Chunk.SequenceNumber)
			d.queries.SetMinSequenceNumber(chunkOrError.Chunk.SequenceNumber)

			chunkSource := d.router.GetChunkSource(chunkOrError.Chunk.StreamID)

			// We reset the stall deadline every time there's progress in
			// the replay session (every time there's chunk message). This
			// works for both send and receive directions, since they both
			// involve reading from the chunk channel.
			d.stallDeadline.Heartbeat()

			select {
			case chunkSource.ChunkChannel() <- *chunkOrError.Chunk:
			case <-d.ctx.Done():
				d.logger.Info("Dispatch loop: context canceled", "cause", context.Cause(d.ctx))
				return
			}

			d.logger.Debug("Waiting for ACK", "sequenceNumber", chunkOrError.Chunk.SequenceNumber)

			select {
			case ackSeqNum := <-d.ackCh:
				d.logger.Debug("ACK", "sequenceNumber", ackSeqNum)

				if ackSeqNum != chunkOrError.Chunk.SequenceNumber {
					d.cancel(
						fmt.Errorf(
							"replay dispatch loop: got ACK for the wrong sequence number (expected %d, got %d)",
							chunkOrError.Chunk.SequenceNumber,
							ackSeqNum,
						),
					)
					return
				}
			case <-d.ctx.Done():
				d.logger.Info("Dispatch loop: context canceled", "cause", context.Cause(d.ctx))
				return
			}

			if chunkOrError.Chunk.EndOfStream {
				d.router.CloseAndDeleteChunkSource(chunkOrError.Chunk.StreamID)
			}
		}
	}
}

func (d *replayDispatcher) IsDone() bool {
	return d.done.Load()
}

func (d *replayDispatcher) setDone() {
	d.done.Store(true)
	d.logger.Info("Replay session is done")
}
