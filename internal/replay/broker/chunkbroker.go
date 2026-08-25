package broker

import (
	"context"
	"fmt"
	"sync"

	"github.com/ivknv/netpb/pkg/database"
	"github.com/ivknv/netpb/pkg/types"
)

// ChunkBroker is the component responsible for delivering the replayed chunks
// from the dispatcher to the appropriate conversation/stream replays. It uses
// hashes ([database.Chunk.PreviousHash] and [database.Chunk.ConversationHash])
// and subscription triggers (supplied by the subscribers) to determine which
// replay ID is the correct recipient for the given chunk.
type ChunkBroker struct {
	mutex sync.Mutex

	lastReplayID types.ConversationReplayID

	subscriptions map[string]hashSubscription
	replayStates  map[types.ConversationReplayID]*replayState

	bufferedChunk         *database.Chunk
	publisherNotification chan struct{}

	hedgeHelper *HedgeHelper

	queryFunc ChunkQueryFunc
}

// ChunkQueryFunc is a function that should check if the chunk matching the
// subscription trigger exists in the database. It must return the sequence
// number of the matching chunk if it exists or 0 otherwise.
//
// previousHash is the conversation hash at the moment of the query.
// minSequenceNumber is the minimum acceptable sequence number of the matching
// chunk.
type ChunkQueryFunc func(
	ctx context.Context,
	previousHash string,
	minSequenceNumber types.SequenceNumber,
	trigger SubscriptionTrigger,
) (*database.Chunk, error)

// NewChunkBroker creates a new [ChunkBroker] instance. queryFunc will be used
// by the subscribers to find the matching chunk when checking if it can be
// delivered. If queryFunc is nil, it will not be used.
func NewChunkBroker(queryFunc ChunkQueryFunc) *ChunkBroker {
	return &ChunkBroker{
		subscriptions:         make(map[string]hashSubscription),
		replayStates:          make(map[types.ConversationReplayID]*replayState),
		publisherNotification: make(chan struct{}, 1),
		hedgeHelper:           NewHedgeHelper(),
		queryFunc:             queryFunc,
	}
}

// Publisher returns a instance of [Publisher] that can be used to publish chunks.
func (b *ChunkBroker) Publisher() Publisher {
	return Publisher{broker: b}
}

// NewSubscriber creates an instance of [Subscriber] that can be used to receive chunks.
func (b *ChunkBroker) NewSubscriber() Subscriber {
	replayID := b.startConversationReplay()
	return Subscriber{broker: b, replayID: replayID}
}

// TotalSubscriptions returns the total number of currently active subscriptions.
// This method exists primarily for testing.
func (b *ChunkBroker) TotalSubscriptions() int {
	b.mutex.Lock()
	defer b.mutex.Unlock()

	count := 0

	for _, hashSub := range b.subscriptions {
		count += len(hashSub)
	}

	return count
}

// HedgeHelper returns the broker's [HedgeHelper] instance. This method exists
// primarily for testing.
func (b *ChunkBroker) HedgeHelper() *HedgeHelper {
	return b.hedgeHelper
}

// HasBufferedChunk returns true if the broker holds a buffered chunk that is
// waiting for a subscription. Returns false otherwise. This method exists
// primarily for testing.
func (b *ChunkBroker) HasBufferedChunk() bool {
	b.mutex.Lock()
	defer b.mutex.Unlock()

	return b.bufferedChunk != nil
}

type slotKey struct {
	replayID types.ConversationReplayID
	slot types.Slot
}

type hashSubscription map[slotKey]*slotSubscription

type replayState struct {
	slots map[types.Slot]*slotReplayState
}

type slotReplayState struct {
	currentHash string
}

type slotSubscription struct {
	trigger       SubscriptionTrigger
	chunkChannel  chan database.Chunk
	cancelChannel chan struct{}
	once          sync.Once
}

func (b *ChunkBroker) startConversationReplay() types.ConversationReplayID {
	b.mutex.Lock()
	defer b.mutex.Unlock()

	b.lastReplayID++
	b.replayStates[b.lastReplayID] = &replayState{slots: make(map[types.Slot]*slotReplayState)}

	return b.lastReplayID
}

func (b *ChunkBroker) endConversationReplay(replayID types.ConversationReplayID) {
	b.mutex.Lock()
	defer b.mutex.Unlock()

	state, ok := b.replayStates[replayID]
	if !ok {
		return
	}

	for slot, slotState := range state.slots {
		if hashSub, ok := b.subscriptions[slotState.currentHash]; ok {
			key := slotKey{replayID: replayID, slot: slot}

			if slotSub, ok := hashSub[key]; ok {
				slotSub.once.Do(func() { close(slotSub.cancelChannel) })
				delete(hashSub, key)
			}

			if len(hashSub) == 0 {
				delete(b.subscriptions, slotState.currentHash)
			}
		}
	}

	delete(b.replayStates, replayID)
}

func (b *ChunkBroker) recvChunk(
	ctx context.Context,
	replayID types.ConversationReplayID,
	trigger SubscriptionTrigger,
) (*database.Chunk, error) {
	slotSub := b.subscribe(replayID, trigger)

	select {
	case chunk := <-slotSub.chunkChannel:
		return &chunk, nil
	case <-ctx.Done():
		b.cancelSubscription(replayID, trigger.Slot)
		return nil, context.Cause(ctx)
	}
}

func (b *ChunkBroker) sendChunk(ctx context.Context, chunk database.Chunk) error {
	for {
		if replayID, slotSub := b.getSubscriptionForSend(&chunk); slotSub != nil {
			select {
			case slotSub.chunkChannel <- chunk:
				b.closeSubscription(replayID, slotSub, &chunk)
				b.hedgeHelper.OnChunkSent(&chunk, replayID)
				return nil
			case <-slotSub.cancelChannel:
				continue
			case <-ctx.Done():
				return context.Cause(ctx)
			}
		}

		if err := b.waitForSubscription(ctx); err != nil {
			return err
		}
	}
}

func (b *ChunkBroker) getSubscriptionForSend(chunk *database.Chunk) (types.ConversationReplayID, *slotSubscription) {
	b.mutex.Lock()
	defer b.mutex.Unlock()

	hashSub, ok := b.subscriptions[chunk.PreviousHash]
	if !ok {
		b.bufferedChunk = chunk
		return 0, nil
	}

	for key, slotSub := range hashSub {
		if ok && slotSub.trigger.Check(chunk) {
			return key.replayID, slotSub
		}
	}

	b.bufferedChunk = chunk

	return 0, nil
}

func (b *ChunkBroker) closeSubscription(
	replayID types.ConversationReplayID,
	slotSub *slotSubscription,
	chunk *database.Chunk,
) {
	b.mutex.Lock()
	defer b.mutex.Unlock()

	hashSub, ok := b.subscriptions[chunk.PreviousHash]
	if !ok {
		return
	}

	key := slotKey{replayID: replayID, slot: chunk.Slot}

	if slotSub == hashSub[key] {
		delete(hashSub, key)
	}

	if len(hashSub) == 0 {
		delete(b.subscriptions, chunk.PreviousHash)
	}

	// Update the conversation replay's new hash
	state, ok := b.replayStates[replayID]
	if ok {
		state.slots[chunk.Slot].currentHash = chunk.HashSoFar
	}
}

func (b *ChunkBroker) cancelSubscription(replayID types.ConversationReplayID, slot types.Slot) {
	b.mutex.Lock()
	defer b.mutex.Unlock()

	state, ok := b.replayStates[replayID]
	if !ok {
		return
	}

	slotState, ok := state.slots[slot]
	if !ok {
		return
	}

	hashSub, ok := b.subscriptions[slotState.currentHash]
	if !ok {
		return
	}

	key := slotKey{replayID: replayID, slot: slot}
	slotSub, ok := hashSub[key]
	if !ok {
		return
	}

	slotSub.once.Do(func() { close(slotSub.cancelChannel) })
	delete(hashSub, key)

	if len(hashSub) == 0 {
		delete(b.subscriptions, slotState.currentHash)
	}
}

func (b *ChunkBroker) waitForSubscription(ctx context.Context) error {
	select {
	case <-b.publisherNotification:
		return nil
	case <-ctx.Done():
		return context.Cause(ctx)
	}
}

func (b *ChunkBroker) subscribe(
	replayID types.ConversationReplayID,
	trigger SubscriptionTrigger,
) *slotSubscription {
	b.mutex.Lock()
	defer b.mutex.Unlock()

	replayState, ok := b.replayStates[replayID]
	if !ok {
		panic(fmt.Errorf("replayID %v is not valid", replayID))
	}

	state, ok := replayState.slots[trigger.Slot]
	if !ok {
		state = &slotReplayState{currentHash: ""}
		replayState.slots[trigger.Slot] = state
	}

	hashSub, ok := b.subscriptions[state.currentHash]
	if !ok {
		hashSub = make(hashSubscription)
		b.subscriptions[state.currentHash] = hashSub
	}

	key := slotKey{replayID: replayID, slot: trigger.Slot}
	slotSub := &slotSubscription{
		trigger:       trigger,
		chunkChannel:  make(chan database.Chunk),
		cancelChannel: make(chan struct{}),
	}
	hashSub[key] = slotSub

	if b.bufferedChunk != nil && trigger.Check(b.bufferedChunk) {
		select {
		case b.publisherNotification <- struct{}{}:
		default:
		}

		b.bufferedChunk = nil
	}

	return slotSub
}

func (b *ChunkBroker) getCurrentHash(replayID types.ConversationReplayID, slot types.Slot) string {
	b.mutex.Lock()
	defer b.mutex.Unlock()

	if replayState, ok := b.replayStates[replayID]; ok {
		if slotState, ok := replayState.slots[slot]; ok {
			return slotState.currentHash
		}
	}

	return ""
}
