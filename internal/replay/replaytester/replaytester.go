package replaytester

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"sync"

	"github.com/ivknv/netpb/pkg/database"
	"github.com/ivknv/netpb/pkg/types"
)

// RunReplayTest runs the replay for the configured playbook. If the replay
// fails in any way, an error is returned.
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
// The actual underlying replay logic must be provided through the setup
// function ([SetupFunc]), which sets up a replay worker for each replayed
// conversation.
//
// This function accepts the playbook as a parameter but does not dispatch the
// chunks in any way, uses them only for queries. Dispatching can be done as a
// separate goroutine that runs alongside this function.
func RunReplayTest(ctx context.Context, setupFunc SetupFunc, chunks []database.Chunk) error {
	tester := replayTester{
		conversationMap: newConversationMap(),
		hashIndex:       newHashIndex(),
		prevHashIndex:   newHashIndex(),
		hashStates:      newHashStateMap(),
		setupFunc:       setupFunc,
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

// SetupFunc is a function that is called by [RunReplayTest] for setting up a
// new group of replay workers for a conversation. This function should assign
// a conversation replay ID and provide a function that the worker will use to
// handle the actual chunk replay.
//
// The function takes the replay-wide context and peer names associated with
// the conversation.
//
// If the setup function fails with an error, the replay will be aborted.
type SetupFunc func(ctx context.Context, peer1 types.PeerName, peer2 types.PeerName) (*SetupResult, error)

// SetupResult is the return value of [SetupFunc], when successful.
type SetupResult struct {
	ReplayID types.ConversationReplayID // Conversation replay ID that was assigned by the setup function
	Handler  Handler                    // Chunk handler for the stream replay worker
}

// Handler is a function that must either send or receive the provided chunk.
// The returned result must contain information about the sent or received
// chunk.
type Handler func(context.Context, *database.Chunk) (*HandlerResult, error)

// HandlerResult is the result returned by [Handler].
type HandlerResult struct {
	EndOfMessage bool   // If true, handler encountered the end of message
	EndOfStream  bool   // If true, handler encountered the end of stream
	Hash         string // Hash that represents the updated stream state
}

type replayTester struct {
	mutex           sync.Mutex
	conversationMap conversationMap
	hashIndex       hashIndex
	prevHashIndex   hashIndex
	hashStates      hashStateMap
	setupFunc       SetupFunc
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
		result, err := tester.setupFunc(ctx, conv.Peer1, conv.Peer2)
		if err != nil {
			cancel(fmt.Errorf("setup function failed: %w", err))
			return context.Cause(ctx)
		}

		for slot := range conv.Slots {
			worker := replayWorker{
				tester:    tester,
				ctx:       ctx,
				cancel:    cancel,
				replayID:  result.ReplayID,
				handler:   result.Handler,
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

	wg.Wait()
	if tester.prevHashIndex.Len() != 0 {
		cancel(errors.New("invalid state after replay, not all chunks were processed"))
		return context.Cause(ctx)
	}

	finalStates := map[types.ConversationID]map[types.Slot]string{}
	for conversationID, conversation := range tester.conversationMap.Conversations() {
		states := map[types.Slot]string{}
		for slot, chunks := range conversation.Slots {
			states[slot] = chunks[len(chunks)-1].HashSoFar
		}

		finalStates[conversationID] = states
	}

	for replayID, endStates := range tester.hashStates.Iterate() {
		found := false

		for conversationID, conversationEndStates := range finalStates {
			if maps.Equal(endStates, conversationEndStates) {
				found = true
				delete(finalStates, conversationID)
				break
			}
		}

		if !found {
			cancel(fmt.Errorf("invalid final state for replayID=%v: %v", replayID, endStates))
			return context.Cause(ctx)
		}
	}

	if len(finalStates) != 0 {
		cancel(fmt.Errorf("not all expected conversations were reproduced during replay: %v", finalStates))
	}

	return context.Cause(ctx)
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

		ok := func() bool {
			w.tester.mutex.Lock()
			defer w.tester.mutex.Unlock()

			// Update the current slot state
			w.tester.hashStates.UpdateSlot(w.replayID, w.slot, result.Hash)

			// Check if the new slot state combination is plausible
			states := w.tester.hashStates.GetActiveSlots(w.replayID)
			_, ok := w.tester.hashIndex.GetChunkByHash(
				newHashIndexKey(w.slot, w.conv.Peer1, w.conv.Peer2, result.Hash),
				func(c *database.Chunk) bool {
					innerFilter := func(chunk *database.Chunk) bool {
						return chunk.ConversationID == c.ConversationID
					}

					for slot, state := range states {
						if slot == w.slot {
							continue
						}

						k := newHashIndexKey(slot, w.conv.Peer1, w.conv.Peer2, state)
						_, ok := w.tester.hashIndex.GetChunkByHash(k, innerFilter)
						if !ok {
							return false
						}
					}

					return true
				},
			)

			if !ok {
				w.cancel(fmt.Errorf("replayID=%v: invalid state %v", w.replayID, states))
			}

			return ok
		}()
		if !ok {
			return
		}

		if result.EndOfMessage {
			switch w.workerType {
			case replayWorkerTypeInput:
				select {
				case w.semaphore <- struct{}{}:
				case <-w.ctx.Done():
					return
				}
			case replayWorkerTypeOutput:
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

	states := w.tester.hashStates.GetActiveSlots(w.replayID)

	filter := func(candidate *database.Chunk) bool {
		_, ok := w.tester.hashIndex.GetChunkByHash(
			newHashIndexKey(w.slot, w.conv.Peer1, w.conv.Peer2, candidate.HashSoFar),
			func(c *database.Chunk) bool {
				innerFilter := func(chunk *database.Chunk) bool {
					return chunk.ConversationID == c.ConversationID
				}

				for slot, state := range states {
					k := newHashIndexKey(slot, w.conv.Peer1, w.conv.Peer2, state)
					_, ok := w.tester.hashIndex.GetChunkByHash(k, innerFilter)
					if !ok {
						return false
					}
				}

				return true
			},
		)
		return ok
	}

	hashIndexKey := newHashIndexKey(w.slot, w.conv.Peer1, w.conv.Peer2, states[w.slot])
	candidate, ok := w.tester.prevHashIndex.GetChunkByHash(hashIndexKey, filter)
	if !ok {
		return nil, fmt.Errorf(
			"replayID %v, slot %v: no continuation for hash index key %+v, states=%v",
			w.replayID,
			w.slot,
			hashIndexKey,
			states,
		)
	}

	w.tester.prevHashIndex.DeleteChunk(hashIndexKey, candidate.SequenceNumber)
	return candidate, nil
}
