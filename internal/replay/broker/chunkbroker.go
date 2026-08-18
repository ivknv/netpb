package broker

import (
	"context"
	"sync"

	"github.com/ivknv/netpb/pkg/database"
	"github.com/ivknv/netpb/pkg/types"
)

// ChunkPredicate is a function that checks if a chunk matches the desired
// criteria. Input chunk is never nil.
type ChunkPredicate func(chunk *database.Chunk) bool

// OnChunkSentCallback is a function that is called every time a chunk is sent
type OnChunkSentCallback func(chunk *database.Chunk, replayID types.ConversationReplayID)

// ChunkBroker is the component responsible for delivering the replayed chunks
// from the dispatcher to the appropriate conversation/stream replays. It uses
// hashes ([database.Chunk.PreviousHash] and [database.Chunk.ConversationHash])
// and predicates (supplied by the subscribers) to determine which replay ID is
// the correct recipient for the given chunk.
type ChunkBroker struct {
	mutex sync.Mutex

	lastReplayID types.ConversationReplayID

	subscriptions map[string]hashSubscription
	replayStates  map[types.ConversationReplayID]string

	bufferedChunk         *database.Chunk
	publisherNotification chan struct{}

	onChunkSent func(chunk *database.Chunk, replayID types.ConversationReplayID)
}

// NewChunkBroker creates a new [ChunkBroker] instance. onChunkSent will be
// called every time a chunk is successfully sent. A nil onChunkSent callback
// is equivalent to a no-op.
func NewChunkBroker(onChunkSent OnChunkSentCallback) *ChunkBroker {
	if onChunkSent == nil {
		onChunkSent = func(*database.Chunk, types.ConversationReplayID) {}
	}

	return &ChunkBroker{
		subscriptions:         make(map[string]hashSubscription),
		replayStates:          make(map[types.ConversationReplayID]string),
		publisherNotification: make(chan struct{}, 1),
		onChunkSent:           onChunkSent,
	}
}

// Publisher returns a instance of [Publisher] that can be used to publish chunks.
func (b *ChunkBroker) Publisher() Publisher {
	return Publisher{broker: b}
}

// Publisher is a minimal broker handle that allows only to send chunks. No
// more than one instance must be active at one time.
type Publisher struct {
	broker *ChunkBroker
}

// SendChunk sends the chunk to the appropriate subscriber. This method blocks
// until either the chunk is delivered or the context is canceled. If there are
// no subscribers for the chunk, the method will wait until there's at least
// one. If unsuccessful, returns the context's cancellation cause.
//
// Context cancellation interrupts the method without breaking the internal
// state. If an error is returned, the chunk has not been sent, but no
// subscription was consumed either.
func (p *Publisher) SendChunk(ctx context.Context, chunk database.Chunk) error {
	return p.broker.sendChunk(ctx, chunk)
}

// NewSubscriber creates an instance of [Subscriber] that can be used to receive chunks.
func (b *ChunkBroker) NewSubscriber() Subscriber {
	replayID := b.startConversationReplay()
	return Subscriber{broker: b, replayID: replayID}
}

// Subscriber is a minimal broker handle that allows only to receive chunks.
// Each subscriber gets assigned a replay ID and can be used to subscribe to
// multiple slots concurrently.
type Subscriber struct {
	broker   *ChunkBroker
	replayID types.ConversationReplayID
}

// Close deletes the associated subscriptions and any state associated with them.
func (s *Subscriber) Close() {
	s.broker.endConversationReplay(s.replayID)
}

// ReplayID returns the replay ID associated with the subscriber.
func (s *Subscriber) ReplayID() types.ConversationReplayID {
	return s.replayID
}

// RecvChunk subscribes for receiving a single chunk with matching stream slot
// that matches the provided predicate. This method blocks until either the
// chunk was received from the broker or the provided context was canceled.
// If successful, returns the received chunk. Otherwise, returns the context's
// cancellation cause.
//
// Context cancellation leads to cancellation of the subscription, publisher
// will look for another subscription instead.
func (s *Subscriber) RecvChunk(
	ctx context.Context,
	slot types.Slot,
	predicate ChunkPredicate,
) (*database.Chunk, error) {
	return s.broker.recvChunk(ctx, s.replayID, slot, predicate)
}

// CurrentHash returns the current conversation hash that represents the
// current state of this conversation replay. It should be noted that the hash
// may get outdated by the time it is used (vulnerable to TOC-TOU bugs), it
// must be used with caution.
func (s *Subscriber) CurrentHash() string {
	return s.broker.getReplayState(s.replayID)
}

// TotalSubscriptions returns the total number of currently active subscriptions.
// This method exists primarily for testing.
func (b *ChunkBroker) TotalSubscriptions() int {
	b.mutex.Lock()
	defer b.mutex.Unlock()

	count := 0

	for _, hashSub := range b.subscriptions {
		for _, convSub := range hashSub {
			count += len(convSub)
		}
	}

	return count
}

// HasBufferedChunk returns true if the broker holds a buffered chunk that is
// waiting for a subscription. Returns false otherwise. This method exists
// primarily for testing.
func (b *ChunkBroker) HasBufferedChunk() bool {
	b.mutex.Lock()
	defer b.mutex.Unlock()

	return b.bufferedChunk != nil
}

type hashSubscription map[types.ConversationReplayID]conversationSubscription
type conversationSubscription map[types.Slot]*slotSubscription

type slotSubscription struct {
	predicate     ChunkPredicate
	chunkChannel  chan database.Chunk
	cancelChannel chan struct{}
	once          sync.Once
}

func (b *ChunkBroker) startConversationReplay() types.ConversationReplayID {
	b.mutex.Lock()
	defer b.mutex.Unlock()

	b.lastReplayID++
	b.replayStates[b.lastReplayID] = ""

	return b.lastReplayID
}

func (b *ChunkBroker) endConversationReplay(replayID types.ConversationReplayID) {
	b.mutex.Lock()
	defer b.mutex.Unlock()

	currentHash := b.replayStates[replayID]

	if hashSub, ok := b.subscriptions[currentHash]; ok {
		delete(hashSub, replayID)

		if convSub, ok := hashSub[replayID]; ok {
			for _, slotSub := range convSub {
				slotSub.once.Do(func() { close(slotSub.cancelChannel) })
			}
		}

		if len(hashSub) == 0 {
			delete(b.subscriptions, currentHash)
		}
	}

	delete(b.replayStates, replayID)
}

func (b *ChunkBroker) recvChunk(
	ctx context.Context,
	replayID types.ConversationReplayID,
	slot types.Slot,
	predicate ChunkPredicate,
) (*database.Chunk, error) {
	slotSub := b.subscribe(replayID, slot, predicate)

	select {
	case chunk := <-slotSub.chunkChannel:
		return &chunk, nil
	case <-ctx.Done():
		b.cancelSubscription(replayID, slot)
		return nil, context.Cause(ctx)
	}
}

func (b *ChunkBroker) sendChunk(ctx context.Context, chunk database.Chunk) error {
	for {
		if replayID, slotSub := b.getSubscriptionForSend(&chunk); slotSub != nil {
			select {
			case slotSub.chunkChannel <- chunk:
				b.closeSubscription(replayID, slotSub, &chunk)
				b.onChunkSent(&chunk, replayID)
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

	for replayID, convSub := range hashSub {
		slotSub, ok := convSub[chunk.Slot]
		if ok && slotSub.predicate(chunk) {
			return replayID, slotSub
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

	convSub, ok := hashSub[replayID]
	if !ok {
		return
	}

	if slotSub == convSub[chunk.Slot] {
		delete(convSub, chunk.Slot)
	}

	delete(hashSub, replayID)

	if len(hashSub) == 0 {
		delete(b.subscriptions, chunk.PreviousHash)
	}

	if len(convSub) > 0 {
		// Relocate the conversation subscription (along with all the
		// slot subscriptions) to the new hash
		newHashSub, ok := b.subscriptions[chunk.ConversationHash]
		if !ok {
			newHashSub = make(hashSubscription)
			b.subscriptions[chunk.ConversationHash] = newHashSub
		}

		newHashSub[replayID] = convSub
	}

	// Update the conversation replay's new hash
	b.replayStates[replayID] = chunk.ConversationHash
}

func (b *ChunkBroker) cancelSubscription(
	replayID types.ConversationReplayID,
	slot types.Slot,
) {
	b.mutex.Lock()
	defer b.mutex.Unlock()

	hash := b.replayStates[replayID]
	hashSub, ok := b.subscriptions[hash]
	if !ok {
		return
	}

	convSub, ok := hashSub[replayID]
	if !ok {
		return
	}

	slotSub, ok := convSub[slot]
	if !ok {
		return
	}

	slotSub.once.Do(func() { close(slotSub.cancelChannel) })
	delete(convSub, slot)

	if len(convSub) == 0 {
		delete(hashSub, replayID)
	}

	if len(hashSub) == 0 {
		delete(b.subscriptions, hash)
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
	slot types.Slot,
	predicate ChunkPredicate,
) *slotSubscription {
	b.mutex.Lock()
	defer b.mutex.Unlock()

	currentHash := b.replayStates[replayID]
	hashSub, ok := b.subscriptions[currentHash]
	if !ok {
		hashSub = make(hashSubscription)
		b.subscriptions[currentHash] = hashSub
	}

	convSub, ok := hashSub[replayID]
	if !ok {
		convSub = make(conversationSubscription)
		hashSub[replayID] = convSub
	}

	slotSub := &slotSubscription{
		predicate:     predicate,
		chunkChannel:  make(chan database.Chunk),
		cancelChannel: make(chan struct{}),
	}

	convSub[slot] = slotSub

	if b.bufferedChunk != nil && b.bufferedChunk.Slot == slot && predicate(b.bufferedChunk) {
		select {
		case b.publisherNotification <- struct{}{}:
		default:
		}

		b.bufferedChunk = nil
	}

	return slotSub
}

func (b *ChunkBroker) getReplayState(replayID types.ConversationReplayID) string {
	b.mutex.Lock()
	defer b.mutex.Unlock()

	return b.replayStates[replayID]
}
