package replaytester

import (
	"context"
	"errors"
	"fmt"
	"sync"

	"github.com/ivknv/netpb/pkg/database"
	"github.com/ivknv/netpb/pkg/types"
)

// RunReplayTest runs the replay for the configured playbook. If the replay fails in any
// way, an error is returned.
//
// This is a utility for testing playbook replay. It supports half-duplex and
// full-duplex scenarios and works at chunk level.
//
// In a half-duplex case, all conversations use only one stream with messages
// alternating between inputs and outputs. Playbooks that exercise these
// scenarios must use slot 0.
//
// In a full-duplex case, all conversations use two streams: slot 1 for input
// messages, slot 2 for output messages. For every input message there must be
// exactly one corresponding output message in a matching order. Output
// messages can arbitrarily lag behind input messages but they cannot precede
// them.
//
// The actual underlying replay logic must be provided through hooks ([Hooks]).
func RunReplayTest(ctx context.Context, hooks Hooks, chunks []database.Chunk) error {
	tester := replayTester{
		chunks:          chunks,
		conversationMap: newConversationMap(),
		hashIndex:       newHashIndex(),
		prevHashIndex:   newHashIndex(),
		hashStates:      newHashStateMap(),
		hooks:           hooks,
	}

	for i := range chunks {
		chunk := &chunks[i]

		tester.conversationMap.AddChunk(chunk)
		tester.hashIndex.AddChunk(
			newHashIndexKey(
				chunk.Slot,
				types.PeerName(chunk.Sender),
				types.PeerName(chunk.Receiver),
				chunk.HashSoFar,
			),
			chunk,
		)

		tester.prevHashIndex.AddChunk(
			newHashIndexKey(
				chunk.Slot,
				types.PeerName(chunk.Sender),
				types.PeerName(chunk.Receiver),
				chunk.PreviousHash,
			),
			chunk,
		)
	}

	return tester.run(ctx)
}

// SetupFunc is a function that is called by [RunReplayTest] for setting
// up a new replay worker that is started per stream. This function should
// assign a conversation replay ID and provide a function that the worker will
// use to handle the actual chunk replay.
type SetupFunc func() (types.ConversationReplayID, Handler)

// DispatchFunc is a function that is called by [RunReplayTest] for
// dispatching a single chunk within the replay session.
type DispatchFunc func(context.Context, *database.Chunk) error

// Handler is a function that must either send or receive the provided chunk.
// The returned result must contain information about the sent or received
// chunk.
type Handler func(context.Context, *database.Chunk) (*HandlerResult, error)

// ValidateStateFunc is a function that must return the sequence number of a
// chunk that matches the specified current conversation state and and a new
// stream hash for the specified slot. It is used to check whether a selected
// chunk is a valid continuation for the current conversation state.
type ValidateStateFunc func(
	ctx context.Context,
	states map[types.Slot]string,
	slot types.Slot,
	streamHash string,
) (types.SequenceNumber, error)

// HandlerResult is the result returned by [Handler].
type HandlerResult struct {
	EndOfMessage bool   // If true, handler encountered the end of message
	EndOfStream  bool   // If true, handler encountered the end of stream
	Hash         string // Hash that represents the updated stream state
}

// Hooks is a set of callbacks that are used by [RunReplayTest] to
// drive the replay.
type Hooks struct {
	Setup         SetupFunc         // See [SetupFunc].
	Dispatch      DispatchFunc      // See [DispatchFunc].
	ValidateState ValidateStateFunc // See [ValidateStateFunc].
}

type replayTester struct {
	mutex           sync.Mutex
	chunks          []database.Chunk
	conversationMap conversationMap
	hashIndex       hashIndex
	prevHashIndex   hashIndex
	hashStates      hashStateMap
	hooks           Hooks
}

func (tester *replayTester) run(parentCtx context.Context) error {
	ctx, cancel := context.WithCancelCause(parentCtx)
	defer cancel(nil)

	wg := sync.WaitGroup{}
	defer wg.Wait()

	inoutSlot := types.Slot(0)
	inSlot := types.Slot(1)
	outSlot := types.Slot(2)

	for _, conv := range tester.conversationMap.Conversations() {
		semaphore := make(chan struct{}, 1000_000)
		replayID, handler := tester.hooks.Setup()

		for slot := range conv.Slots {
			worker := replayWorker{
				tester:    tester,
				ctx:       ctx,
				cancel:    cancel,
				replayID:  replayID,
				handler:   handler,
				slot:      slot,
				conv:      conv,
				semaphore: semaphore,
			}

			switch slot {
			case inSlot:
				worker.workerType = replayWorkerTypeInput
			case outSlot:
				worker.workerType = replayWorkerTypeOutput
			case inoutSlot:
				worker.workerType = replayWorkerTypeBoth
			default:
				cancel(fmt.Errorf("only slots %v, %v and %v are allowed in the test", inoutSlot, inSlot, outSlot))
				return context.Cause(ctx)
			}

			wg.Go(worker.run)
		}
	}

	for _, chunk := range tester.chunks {
		err := tester.hooks.Dispatch(ctx, &chunk)
		if err != nil {
			cancel(fmt.Errorf("Dispatch at SequenceNumber=%v: %w", chunk.SequenceNumber, err))
			return context.Cause(ctx)
		}
	}

	wg.Wait()
	if tester.prevHashIndex.Len() != 0 {
		cancel(errors.New("invalid state after replay, not all chunks were processed"))
	}

	return context.Cause(ctx)
}

func (tester *replayTester) updateHashState(
	replayID types.ConversationReplayID,
	slot types.Slot,
	hash string,
) {
	tester.mutex.Lock()
	defer tester.mutex.Unlock()

	tester.hashStates.UpdateSlot(replayID, slot, hash)
}

type replayWorkerType int

var (
	replayWorkerTypeInput  replayWorkerType = 1
	replayWorkerTypeOutput replayWorkerType = 2
	replayWorkerTypeBoth   replayWorkerType = 3
)

type replayWorker struct {
	tester *replayTester

	ctx      context.Context
	cancel   context.CancelCauseFunc
	replayID types.ConversationReplayID
	handler  Handler
	slot     types.Slot
	conv     conversationEntry

	workerType replayWorkerType
	semaphore  chan struct{}
}

func (w *replayWorker) run() {
	messageIsActive := false

	for {
		if w.workerType == replayWorkerTypeOutput && !messageIsActive {
			select {
			case <-w.semaphore:
				messageIsActive = true
			case <-w.ctx.Done():
				return
			}
		}

		chunk, err := w.pickNextChunk()
		if err != nil {
			w.cancel(err)
			return
		}

		result, err := w.handler(w.ctx, chunk)
		if err != nil {
			w.cancel(err)
			return
		}

		w.tester.updateHashState(w.replayID, w.slot, result.Hash)

		if result.EndOfMessage {
			if w.workerType == replayWorkerTypeInput {
				select {
				case w.semaphore <- struct{}{}:
				case <-w.ctx.Done():
					return
				}
			} else if w.workerType == replayWorkerTypeOutput {
				messageIsActive = false
			}
		}

		if result.EndOfStream {
			break
		}
	}
}

func (w *replayWorker) pickNextChunk() (*database.Chunk, error) {
	w.tester.mutex.Lock()
	defer w.tester.mutex.Unlock()

	currentHash := w.tester.hashStates.GetCurrentHash(w.replayID, w.slot)
	hashIndexKey := newHashIndexKey(w.slot, w.conv.Peer1, w.conv.Peer2, currentHash)
	states := w.tester.hashStates.GetActiveSlots(w.replayID)

	visited := make(map[types.SequenceNumber]struct{})
	filter := func(chunk *database.Chunk) bool {
		_, ok := visited[chunk.SequenceNumber]
		return !ok
	}

	for {
		candidate, ok := w.tester.prevHashIndex.GetChunkByHash(hashIndexKey, filter)
		if !ok {
			return nil, fmt.Errorf(
				"replayID %v, slot %v: no continuation for hash index key \"%+v\", states=%v",
				w.replayID,
				w.slot,
				hashIndexKey,
				states,
			)
		}

		queryResult, err := w.tester.hooks.ValidateState(w.ctx, states, w.slot, candidate.HashSoFar)
		if err != nil {
			return nil, fmt.Errorf("ValidateState: %w", err)
		}

		if queryResult == 0 {
			visited[candidate.SequenceNumber] = struct{}{}
			continue
		}

		w.tester.prevHashIndex.DeleteChunk(hashIndexKey, candidate.SequenceNumber)
		return candidate, nil
	}
}
