package replaytests

import (
	"context"
	"slices"
	"sync"
	"testing"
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

func (r *ReplayTester) Run(parentCtx context.Context, t *testing.T) {
	ctx, cancel := context.WithCancel(parentCtx)
	defer cancel()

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
				subscriber: sub,
				slot:       slot,
				conv:       conv,
				t:          t,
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
				t.Fatalf("only slots %v, %v and %v are allowed in the test", inoutSlot, inSlot, outSlot)
			}

			wg.Go(worker.Run)
		}
	}

	for _, chunk := range r.chunks {
		err := pub.SendChunk(ctx, chunk)
		if err != nil {
			cancel()
			t.Fatalf("SendChunk at SequenceNumber=%v: %v", chunk.SequenceNumber, err)
		}
	}

	wg.Wait()

	if subCount := r.broker.TotalSubscriptions(); subCount != 0 {
		t.Fatalf("expected 0 subscriptions, got %v instead", subCount)
	}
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
	subscriber broker.Subscriber
	slot       types.Slot
	conv       ConversationEntry
	t          *testing.T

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

		chunk := w.pickNextChunk()
		if chunk == nil {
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
			w.t.Errorf(
				"RecvChunk replayID=%v, chunk=%+v: %v",
				w.subscriber.ReplayID(),
				chunk,
				err,
			)
			return
		}

		if !trigger.Check(receivedChunk) {
			w.t.Errorf(
				"got unexpected chunk: %+v, trigger: %+v",
				*receivedChunk,
				trigger,
			)
			return
		}

		if w.updateHashState(receivedChunk) {
			subscription.Accept()
		} else {
			return
		}

		if receivedChunk.EndOfMessage {
			if w.workerType == replayWorkerTypeInput && !receivedChunk.EndOfConversation {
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
		var endOfConversation bool

		if slices.Contains(w.replay.senderRoles, chunk.Sender) {
			endOfStream = chunk.EndOfStream
			endOfConversation = chunk.EndOfConversation
		} else {
			endOfStream = receivedChunk.EndOfStream
			endOfConversation = receivedChunk.EndOfConversation
		}

		if endOfStream {
			w.subscriber.CloseSlot(w.slot)

			if endOfConversation {
				w.subscriber.Close()
			}

			break
		}
	}
}

func (w *replayWorker) pickNextChunk() *database.Chunk {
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
			w.t.Errorf(
				"replayID %v, slot %v: no continuation for hash \"%v\"",
				w.subscriber.ReplayID(),
				w.slot,
				currentHash,
			)
			return nil
		}

		trigger := broker.SubscriptionTrigger{
			StreamHash: candidate.HashSoFar,
			Slot:       w.slot,
		}

		queryResult, err := w.replay.chunkQueryFunc(w.ctx, states, 0, &trigger)
		if err != nil {
			w.t.Errorf("chunkQueryFunc: %v", err)
			return nil
		}

		if queryResult == nil {
			visited[candidate.SequenceNumber] = struct{}{}
			continue
		}

		w.replay.prevHashIndex.DeleteChunk(hashIndexKey, candidate.SequenceNumber)
		return candidate
	}
}

func (w *replayWorker) updateHashState(receivedChunk *database.Chunk) bool {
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
			w.t.Errorf("invalid state %v for conversationID=%v", slotState, receivedChunk.StreamID)
			return false
		}
	}

	return true
}
