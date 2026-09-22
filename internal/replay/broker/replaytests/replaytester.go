package replaytests

import (
	"context"
	"fmt"
	"slices"
	"sync"
	"time"

	"github.com/ivknv/netpb/internal/replay/broker"
	"github.com/ivknv/netpb/pkg/database"
	"github.com/ivknv/netpb/pkg/types"
)

type ReplayTester struct {
	mutex           sync.Mutex
	chunks          []database.Chunk
	broker          *broker.ChunkBroker
	conversationMap ConversationMap
	hashIndex       HashIndex
	prevHashIndex   HashIndex
	hashStates      HashStateMap

	chunkQueryFunc broker.ChunkQueryFunc
	convQueryFunc  broker.ConversationQueryFunc
	checkStateFunc broker.CheckStateQueryFunc

	senderRoles []types.Sender
}

func NewReplayTester(chunks []database.Chunk, senderRoles []types.Sender) *ReplayTester {
	checkStateFunc := MakeCheckStateQueryFunc(chunks)

	replay := ReplayTester{
		chunks:          chunks,
		conversationMap: NewConversationMap(),
		hashIndex:       NewHashIndex(),
		prevHashIndex:   NewHashIndex(),
		hashStates:      NewHashStateMap(),
		chunkQueryFunc:  MakeChunkQueryFunc(chunks, checkStateFunc),
		convQueryFunc:   MakeConversationQueryFunc(chunks),
		checkStateFunc:  checkStateFunc,
		senderRoles:     senderRoles,
	}

	for i := range chunks {
		chunk := &chunks[i]

		replay.conversationMap.AddChunk(chunk)
		replay.hashIndex.AddChunk(
			NewHashIndexKey(
				chunk.Slot,
				types.PeerName(chunk.Sender),
				types.PeerName(chunk.Receiver),
				chunk.HashSoFar,
			),
			chunk,
		)

		replay.prevHashIndex.AddChunk(
			NewHashIndexKey(
				chunk.Slot,
				types.PeerName(chunk.Sender),
				types.PeerName(chunk.Receiver),
				chunk.PreviousHash,
			),
			chunk,
		)
	}

	replay.broker = broker.NewChunkBroker(
		replay.chunkQueryFunc,
		replay.convQueryFunc,
		replay.checkStateFunc,
	)

	return &replay
}

func (r *ReplayTester) Run(parentCtx context.Context) error {
	ctx, cancel := context.WithCancelCause(parentCtx)
	defer cancel(nil)

	wg := sync.WaitGroup{}
	defer wg.Wait()

	pub := r.broker.Publisher()

	inoutSlot := types.Slot(0)
	inSlot := types.Slot(1)
	outSlot := types.Slot(2)

	for _, conv := range r.conversationMap.Conversations() {
		sub := r.broker.NewSubscriber()

		semaphore := make(chan struct{}, 1000_000)

		for slot := range conv.Slots {
			worker := replayWorker{
				replay:     r,
				ctx:        ctx,
				cancel:     cancel,
				subscriber: sub,
				slot:       slot,
				conv:       conv,
				semaphore:  semaphore,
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

			wg.Go(worker.Run)
		}
	}

	for _, chunk := range r.chunks {
		err := pub.SendChunk(ctx, chunk)
		if err != nil {
			cancel(fmt.Errorf("SendChunk at SequenceNumber=%v: %w", chunk.SequenceNumber, err))
			return context.Cause(ctx)
		}
	}

	wg.Wait()

	if subCount := r.broker.TotalSubscriptions(); subCount != 0 {
		cancel(fmt.Errorf("expected 0 subscriptions, got %v instead", subCount))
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
	replay *ReplayTester

	ctx        context.Context
	cancel     context.CancelCauseFunc
	subscriber broker.Subscriber
	slot       types.Slot
	conv       ConversationEntry

	workerType replayWorkerType
	semaphore  chan struct{}
}

func (w *replayWorker) Run() {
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

		trigger := broker.SubscriptionTrigger{
			Slot:        chunk.Slot,
			Sender:      chunk.Sender,
			Receiver:    chunk.Receiver,
			MsgNumber:   chunk.MsgNumber,
			ChunkNumber: chunk.ChunkNumber,
		}

		if slices.Contains(w.replay.senderRoles, chunk.Sender) {
			trigger.StreamHash = chunk.HashSoFar
		}

		subscription := w.subscriber.Subscribe(w.ctx, trigger, 50 * time.Millisecond)
		receivedChunk, err := subscription.Recv()

		if err != nil {
			w.cancel(fmt.Errorf(
				"RecvChunk replayID=%v, chunk=%+v: %w",
				w.subscriber.ReplayID(),
				chunk,
				err,
			))
			return
		}

		if !trigger.Check(receivedChunk) {
			w.cancel(fmt.Errorf(
				"got unexpected chunk: %+v, trigger: %+v",
				*receivedChunk,
				trigger,
			))
			return
		}

		if err := w.updateHashState(receivedChunk); err != nil {
			w.cancel(err)
			return
		} else {
			subscription.Accept()
		}

		if receivedChunk.EndOfMessage {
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

		var endOfStream bool
		if slices.Contains(w.replay.senderRoles, chunk.Sender) {
			endOfStream = chunk.EndOfStream && chunk.EndOfMessage
		} else {
			endOfStream = receivedChunk.EndOfStream && receivedChunk.EndOfMessage
		}

		if endOfStream {
			break
		}
	}
}

func (w *replayWorker) pickNextChunk() (*database.Chunk, error) {
	w.replay.mutex.Lock()
	defer w.replay.mutex.Unlock()

	currentHash := w.replay.hashStates.GetCurrentHash(w.subscriber.ReplayID(), w.slot)
	hashIndexKey := NewHashIndexKey(w.slot, w.conv.Peer1, w.conv.Peer2, currentHash)
	states := w.replay.hashStates.GetActiveSlots(w.subscriber.ReplayID())

	visited := make(map[types.SequenceNumber]struct{})
	filter := func(chunk *database.Chunk) bool {
		_, ok := visited[chunk.SequenceNumber]
		return !ok
	}

	for {
		candidate, ok := w.replay.prevHashIndex.GetChunkByHash(hashIndexKey, filter)
		if !ok {
			return nil, fmt.Errorf(
				"replayID %v, slot %v: no continuation for hash index key \"%+v\", states=%v",
				w.subscriber.ReplayID(),
				w.slot,
				hashIndexKey,
				states,
			)
		}

		trigger := broker.SubscriptionTrigger{
			StreamHash: candidate.HashSoFar,
			Slot:       w.slot,
		}

		queryResult, err := w.replay.chunkQueryFunc(w.ctx, states, 0, trigger)
		if err != nil {
			return nil, fmt.Errorf("chunkQueryFunc: %w", err)
		}

		if queryResult == nil {
			visited[candidate.SequenceNumber] = struct{}{}
			continue
		}

		w.replay.prevHashIndex.DeleteChunk(hashIndexKey, candidate.SequenceNumber)
		return candidate, nil
	}
}

func (w *replayWorker) updateHashState(receivedChunk *database.Chunk) error {
	w.replay.mutex.Lock()
	defer w.replay.mutex.Unlock()

	filter := func(c *database.Chunk) bool {
		return c.StreamID == receivedChunk.StreamID
	}

	w.replay.hashStates.UpdateSlot(w.subscriber.ReplayID(), receivedChunk.Slot, receivedChunk.HashSoFar)
	for slot, slotState := range w.replay.hashStates.GetActiveSlots(w.subscriber.ReplayID()) {
		key := NewHashIndexKey(slot, w.conv.Peer1, w.conv.Peer2, slotState)
		if _, ok := w.replay.hashIndex.GetChunkByHash(key, filter); !ok {
			w.replay.hashStates.UpdateSlot(w.subscriber.ReplayID(), receivedChunk.Slot, receivedChunk.PreviousHash)
			return fmt.Errorf("invalid state %v for conversationID=%v", slotState, receivedChunk.StreamID)
		}
	}

	return nil
}
