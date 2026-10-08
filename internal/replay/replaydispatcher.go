package replay

import (
	"context"
	"fmt"
	"log/slog"
	"runtime/debug"
	"sync"
	"sync/atomic"

	"github.com/ivknv/netpb/internal/replay/broker"
	"github.com/ivknv/netpb/internal/replay/stalldeadline"
	"github.com/ivknv/netpb/pkg/database"
	"github.com/ivknv/netpb/pkg/types"
)

type replayDispatcher struct {
	deps replayDispatcherDeps

	done           atomic.Bool
	sequenceNumber atomic.Int64
	lastAck        atomic.Int64
	chunkCount     int64

	wg sync.WaitGroup
}

type replayDispatcherDeps struct {
	Context       context.Context
	Cancel        context.CancelCauseFunc
	Publisher     broker.Publisher
	StallDeadline *stalldeadline.StallDeadline
	Playbook      *database.Playbook
	Logger        *slog.Logger
}

func newReplayDispatcher(deps replayDispatcherDeps) *replayDispatcher {
	return &replayDispatcher{deps: deps}
}

// Get sequence number of the last chunk that was retrieved from the database.
// This value gets updated every time the dispatch loop progresses.
func (d *replayDispatcher) SequenceNumber() types.SequenceNumber {
	return types.SequenceNumber(d.sequenceNumber.Load())
}

func (d *replayDispatcher) StallDeadline() *stalldeadline.StallDeadline {
	return d.deps.StallDeadline
}

// AckChunk acknowledges that a chunk has been processed
func (d *replayDispatcher) AckChunk(sequenceNumber types.SequenceNumber) error {
	if int64(sequenceNumber) >= d.chunkCount {
		d.setDone()
	}

	return nil
}

func (d *replayDispatcher) DispatchLoop() {
	defer func() {
		if err := recover(); err != nil {
			d.deps.Logger.Error("Panic in the dispatch loop", "err", err, "stack", debug.Stack())
			d.deps.Cancel(fmt.Errorf("panic: %v\n%s", err, debug.Stack()))
		}

		if d.deps.Context.Err() != nil && context.Cause(d.deps.Context) != context.Canceled {
			d.deps.Logger.Error("Context error", "cause", context.Cause(d.deps.Context))
		}

		d.deps.StallDeadline.Stop()
		d.deps.Cancel(nil)

		d.deps.Logger.Debug("Waiting for background goroutines to finish")
		d.wg.Wait()

		d.deps.Logger.Info("Dispatch loop exited")
	}()

	chunkCount, err := func() (int64, error) {
		tx, err := d.deps.Playbook.Begin()
		if err != nil {
			return 0, err
		}
		defer func() { _ = tx.Rollback() }()

		return tx.GetChunkCount(d.deps.Context)
	}()
	if err != nil {
		d.deps.Cancel(err)
		return
	}

	d.chunkCount = chunkCount

	chunks := func(yield func(*database.Chunk, error) bool) {
		tx, err := d.deps.Playbook.Begin()
		if err != nil {
			_ = yield(nil, err)
			return
		}
		defer func() { _ = tx.Rollback() }()

		tx.GetAllChunks(d.deps.Context)(yield)
	}

	for chunk, err := range chunks {
		if err != nil {
			d.deps.Cancel(err)
			return
		}

		if d.deps.Context.Err() != nil {
			return
		}

		d.deps.Logger.Debug(
			"Next chunk",
			"SequenceNumber", chunk.SequenceNumber,
			"ConversationID", chunk.ConversationID,
			"ChunkNumber", chunk.ChunkNumber,
			"Sender", chunk.Sender,
			"Receiver", chunk.Receiver,
		)

		d.sequenceNumber.Store(int64(chunk.SequenceNumber))

		// We reset the stall deadline every time there's progress in the
		// replay session (every time we get the next chunk).
		d.deps.StallDeadline.Heartbeat()

		if err := d.deps.Publisher.SendChunk(d.deps.Context, *chunk); err != nil {
			d.deps.Cancel(err)
			return
		}
	}
}

func (d *replayDispatcher) IsDone() bool {
	return d.done.Load()
}

func (d *replayDispatcher) setDone() {
	d.done.Store(true)
	d.deps.Logger.Info("Replay session is done")
}
