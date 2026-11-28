package broker

import (
	"context"
	"errors"
	"fmt"
	"iter"
	"slices"
	"sync"
	"sync/atomic"

	"github.com/ivknv/netpb/pkg/types"
)

// ChunkBroker is the component responsible for delivering the replayed chunks
// from the dispatcher to the appropriate conversation/stream replays. It uses
// stream hashes ([types.Chunk.PreviousHash] and [types.Chunk.HashSoFar])
// and subscription triggers (supplied by the subscribers) to determine which
// replay ID is the correct recipient for the given chunk.
type ChunkBroker struct {
	mutex sync.Mutex

	stateTracker stateTracker
	router       conversationRouter

	bufferedChunk         *types.Chunk
	publisherNotification chan struct{}

	hedgeHelper *hedgeHelper

	queryFunc             ChunkQueryFunc
	conversationQueryFunc ConversationQueryFunc
	checkStateFunc        CheckStateQueryFunc

	replayQueue        []types.ConversationID
	conversationStates map[types.ConversationID]types.SequenceNumber

	switchingEnabled atomic.Bool
}

// ChunkQueryFunc is a function that should check if the chunk matching the
// current conversation state and subscription trigger exists in the database.
// It must return the matching chunk if it exists or nil otherwise.
//
// currentHashes is a map of current stream hashes for each slot at the moment
// of the query. minSequenceNumber is the minimum acceptable sequence number for
// the matching chunk.
type ChunkQueryFunc func(
	ctx context.Context,
	currentHashes map[types.Slot]string,
	minSequenceNumber types.SequenceNumber,
	trigger SubscriptionTrigger,
) (*types.Chunk, error)

// ConversationQueryFunc is a function that reads the conversation chunks from
// the database up until it hits the end of conversation.
type ConversationQueryFunc func(
	ctx context.Context,
	conversationID types.ConversationID,
) iter.Seq2[*types.Chunk, error]

// CheckStateQueryFunc is a function that should check if a conversation with
// the given ID is compatible with the current state. If the conversation
// matches the state, the function must return true (and false otherwise).
//
// currentHashes is a map of current stream hashes for each slot at the moment
// of the query, which represents the current conversation replay state that
// must be matched.
type CheckStateQueryFunc func(
	ctx context.Context,
	conversationID types.ConversationID,
	currentHashes map[types.Slot]string,
) (bool, error)

// NewChunkBroker creates a new [ChunkBroker] instance. queryFunc will be used
// by the subscribers to find the matching chunk when checking if it can be
// delivered. If queryFunc is nil, it will not be used. conversationQueryFunc
// is used for replaying conversation chunks on conversation mismatch.
func NewChunkBroker(
	queryFunc ChunkQueryFunc,
	conversationQueryFunc ConversationQueryFunc,
	checkStateFunc CheckStateQueryFunc,
) *ChunkBroker {
	broker := ChunkBroker{
		stateTracker:          newStateTracker(),
		router:                newConversationRouter(),
		publisherNotification: make(chan struct{}, 1),
		hedgeHelper:           newHedgeHelper(),
		queryFunc:             queryFunc,
		conversationQueryFunc: conversationQueryFunc,
		checkStateFunc:        checkStateFunc,
		conversationStates:    make(map[types.ConversationID]types.SequenceNumber),
	}
	broker.switchingEnabled.Store(true)

	return &broker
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

	return b.stateTracker.TotalSubscriptionCount()
}

// HedgeHelper returns the broker's [hedgeHelper] instance. This method exists
// primarily for testing.
func (b *ChunkBroker) HedgeHelper() *hedgeHelper {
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

// SwitchingEnabled returns true if conversation switching is enabled (true by default).
func (b *ChunkBroker) SwitchingEnabled() bool {
	return b.switchingEnabled.Load()
}

// SetSwitchingEnabled enables/disables conversation switching.
func (b *ChunkBroker) SetSwitchingEnabled(enabled bool) {
	b.switchingEnabled.Store(enabled)
}

func (b *ChunkBroker) startConversationReplay() types.ConversationReplayID {
	b.mutex.Lock()
	defer b.mutex.Unlock()

	return b.stateTracker.AddConversation()
}

func (b *ChunkBroker) publishChunk(ctx context.Context, chunk types.Chunk) error {
	for {
		success, err := b.publishChunkImpl(ctx, chunk)
		if err != nil {
			return err
		}

		if success {
			b.updateLastSentSequenceNumber(chunk.ConversationID, chunk.SequenceNumber)
			return nil
		}

		for len(b.replayQueue) > 0 {
			conversationID := b.replayQueue[len(b.replayQueue)-1]

			lastSequenceNumber := b.getLastSentSequenceNumber(conversationID)
			failed := false

			for chunk, err := range b.conversationQueryFunc(ctx, conversationID) {
				if err != nil {
					return err
				}

				if chunk.SequenceNumber > lastSequenceNumber {
					break
				}

				success, err := b.publishChunkImpl(ctx, *chunk)
				if err != nil {
					return err
				}

				if !success {
					failed = true
					break
				}
			}

			if !failed {
				b.replayQueue = slices.Delete(
					b.replayQueue,
					len(b.replayQueue)-1,
					len(b.replayQueue),
				)
			}
		}
	}
}

func (b *ChunkBroker) publishChunkImpl(ctx context.Context, chunk types.Chunk) (bool, error) {
outerLoop:
	for {
		var replayID types.ConversationReplayID
		var slotState *internalSlotState
		var sub *internalSubscription
		routeMismatch := false

		func() {
			b.mutex.Lock()
			defer b.mutex.Unlock()

			replayID = b.router.GetReplayID(chunk.ConversationID)
			if replayID != 0 {
				slotState = b.stateTracker.GetSlotState(replayID, chunk.Slot)

				if slotState != nil {
					sub = slotState.Subscription
					routeMismatch = sub != nil && !sub.Trigger().Check(&chunk)
				}
			} else {
				replayID, slotState = b.stateTracker.FindSubscription(&chunk)

				if slotState != nil {
					sub = slotState.Subscription
					b.router.SetRoute(replayID, chunk.ConversationID)
				}
			}

			if sub == nil || routeMismatch {
				b.bufferedChunk = &chunk
			}
		}()

		if slotState != nil {
			// Skip the chunk if it (or an equivalent chunk) was already sent
			if slotState.LastMsgNumber > chunk.MsgNumber {
				return true, nil
			}

			if slotState.LastMsgNumber == chunk.MsgNumber && slotState.LastChunkNumber >= chunk.ChunkNumber {
				return true, nil
			}

			if slotState.CurrentHash != chunk.PreviousHash {
				return false, fmt.Errorf("%w: slot's current hash does not match chunk's previous hash", ErrInvalidState)
			}
		}

		if routeMismatch && b.SwitchingEnabled() {
			// Find the chunk that the subscriber expected instead of what was sent
			hashes := b.getCurrentHashes(replayID)
			minSequenceNumber := max(b.hedgeHelper.LastSequenceNumber(), chunk.SequenceNumber) + 1

			for {
				expectedChunk, err := b.queryFunc(ctx, hashes, minSequenceNumber, sub.Trigger())
				if err != nil {
					return false, err
				}

				if expectedChunk == nil || expectedChunk.ConversationID == chunk.ConversationID {
					// The "correct" chunk doesn't appear to exist, the mismatch
					// cannot be resolved.

					b.cancelSubscription(
						replayID,
						chunk.Slot,
						sub,
						fmt.Errorf(
							"%w: broker could not find recipient for SequenceNumber=%v",
							&UndeliverableChunkError{
								ReplayID:          replayID,
								Trigger:           sub.Trigger(),
								CurrentHashes:     hashes,
								MinSequenceNumber: minSequenceNumber,
								Chunk:             &chunk,
							},
							chunk.SequenceNumber,
						),
					)

					continue outerLoop
				}

				var otherReplayID types.ConversationReplayID

				// We found the expected chunk, we have to update the routes accordingly
				func() {
					b.mutex.Lock()
					defer b.mutex.Unlock()

					otherReplayID = b.router.GetReplayID(expectedChunk.ConversationID)
				}()

				if otherReplayID != 0 {
					// The expected chunk is routed to a different replay ID.
					// We may be able to swap the routes if other replay ID
					// is in a compatible state.
					canSwap, err := b.checkStateFunc(
						ctx,
						chunk.ConversationID,
						b.getCurrentHashes(otherReplayID),
					)
					if err != nil {
						return false, err
					}

					if canSwap {
						func() {
							b.mutex.Lock()
							defer b.mutex.Unlock()

							// Detect possible swap loops. If there has already
							// been a swap with this sequence number in the
							// past, that's a loop.
							canSwap = !b.stateTracker.HasSwitchedBefore(
								otherReplayID,
								chunk.SequenceNumber,
							)
						}()
					}

					if !canSwap {
						minSequenceNumber = expectedChunk.SequenceNumber + 1
						continue
					}

					func() {
						b.mutex.Lock()
						defer b.mutex.Unlock()

						b.router.SwapRoutes(replayID, otherReplayID)
						b.stateTracker.RecordSwitch(otherReplayID, chunk.SequenceNumber)
					}()

					// We have to replay both conversations to let both
					// replays catch up.
					b.replayQueue = append(b.replayQueue, expectedChunk.ConversationID)
					b.replayQueue = append(b.replayQueue, chunk.ConversationID)
				} else {
					// The expected chunk is not routed to any other replay,
					// we can just take it.
					func() {
						b.mutex.Lock()
						defer b.mutex.Unlock()

						b.router.SetRoute(replayID, expectedChunk.ConversationID)
					}()

					// We have to replay the conversation, since it was
					// meant for some other subscriber.
					b.replayQueue = append(b.replayQueue, chunk.ConversationID)
				}

				return false, nil
			}
		} else if routeMismatch {
			b.cancelSubscription(
				replayID,
				chunk.Slot,
				sub,
				fmt.Errorf(
					"%w: because conversation switching is disabled (SequenceNumber=%v)",
					&UndeliverableChunkError{
						ReplayID:      replayID,
						Trigger:       sub.Trigger(),
						CurrentHashes: b.getCurrentHashes(replayID),
						Chunk:         &chunk,
					},
					chunk.SequenceNumber,
				),
			)

			continue
		}

		if sub != nil {
			select {
			case sub.ChunkChannel() <- chunk:
				select {
				case <-sub.AcceptChannel():
					b.closeSubscription(replayID, &chunk, sub)
					b.hedgeHelper.OnChunkSent(&chunk)
					return true, nil
				case <-sub.CancelChannel():
					continue
				case <-ctx.Done():
					return false, ctx.Err()
				}
			case <-sub.CancelChannel():
				continue
			case <-ctx.Done():
				return false, ctx.Err()
			}
		}

		if err := b.waitForSubscription(ctx); err != nil {
			return false, err
		}
	}
}

func (b *ChunkBroker) closeSubscription(
	replayID types.ConversationReplayID,
	chunk *types.Chunk,
	sub *internalSubscription,
) {
	b.mutex.Lock()
	defer b.mutex.Unlock()

	_ = b.stateTracker.UpdateSlot(
		replayID,
		chunk.Slot,
		func(s internalSlotState) internalSlotState {
			// Avoid overwriting a different subscription
			if s.Subscription == sub {
				s.Subscription = nil
			}

			s.CurrentHash = chunk.Hash
			s.LastMsgNumber = chunk.MsgNumber
			s.LastChunkNumber = chunk.ChunkNumber

			return s
		},
	)

	if chunk.EndOfConversation && chunk.EndOfMessage && chunk.EndOfStream {
		b.stateTracker.DeleteConversation(replayID)
		b.router.DeleteRoute(replayID)
		delete(b.conversationStates, chunk.ConversationID)
	}

	// Let the subscriber know that the subscription has been closed
	sub.Ack()
}

func (b *ChunkBroker) abandonReplayID(replayID types.ConversationReplayID) {
	b.mutex.Lock()
	defer b.mutex.Unlock()

	if b.router.GetConversationID(replayID) != 0 {
		panic(errors.New("internal error: misuse of abandonReplayID()"))
	}

	b.stateTracker.DeleteConversation(replayID)
}

func (b *ChunkBroker) cancelSubscription(
	replayID types.ConversationReplayID,
	slot types.Slot,
	subscription *internalSubscription,
	cause error,
) {
	b.mutex.Lock()
	defer b.mutex.Unlock()

	b.stateTracker.CancelSubscription(replayID, slot, subscription, cause)
}

func (b *ChunkBroker) waitForSubscription(ctx context.Context) error {
	select {
	case <-b.publisherNotification:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (b *ChunkBroker) subscribe(
	replayID types.ConversationReplayID,
	trigger SubscriptionTrigger,
) *internalSubscription {
	b.mutex.Lock()
	defer b.mutex.Unlock()

	slotSub := newInternalSubscription(trigger)
	newState := b.stateTracker.UpdateSlot(
		replayID,
		trigger.Slot,
		func(s internalSlotState) internalSlotState {
			if s.Subscription != nil && s.Subscription.IsActive() {
				panic(fmt.Errorf(
					"replayid=%v, slot=%v: attempt to overwrite an active subscription",
					replayID,
					trigger.Slot,
				))
			}

			s.Subscription = slotSub
			return s
		},
	)

	if newState == nil {
		panic(fmt.Errorf("replayID=%v does not exist", replayID))
	}

	conversationID := b.router.GetConversationID(replayID)

	notify := false
	if b.bufferedChunk != nil {
		if conversationID == 0 {
			notify = (newState.CurrentHash == b.bufferedChunk.PreviousHash && trigger.Check(b.bufferedChunk))
		} else {
			// Wake up the publisher regardless of whether it actually matches
			// to be able to detect mismatch and trigger a switch
			notify = (b.bufferedChunk.ConversationID == conversationID)
		}
	}

	if notify {
		select {
		case b.publisherNotification <- struct{}{}:
		default:
		}

		b.bufferedChunk = nil
	}

	return slotSub
}

func (b *ChunkBroker) getCurrentHashes(replayID types.ConversationReplayID) map[types.Slot]string {
	b.mutex.Lock()
	defer b.mutex.Unlock()

	hashes := make(map[types.Slot]string)
	for slot, slotState := range b.stateTracker.GetActiveSlots(replayID) {
		if slotState.CurrentHash != "" {
			hashes[slot] = slotState.CurrentHash
		}
	}

	return hashes
}

func (b *ChunkBroker) getCurrentHash(replayID types.ConversationReplayID, slot types.Slot) string {
	b.mutex.Lock()
	defer b.mutex.Unlock()

	slotState := b.stateTracker.GetSlotState(replayID, slot)
	if slotState != nil {
		return slotState.CurrentHash
	}

	return ""
}

func (b *ChunkBroker) getLastSentSequenceNumber(conversationID types.ConversationID) types.SequenceNumber {
	b.mutex.Lock()
	defer b.mutex.Unlock()

	return b.conversationStates[conversationID]
}

func (b *ChunkBroker) updateLastSentSequenceNumber(conversationID types.ConversationID, sequenceNumber types.SequenceNumber) {
	b.mutex.Lock()
	defer b.mutex.Unlock()

	lastSequenceNumber := b.conversationStates[conversationID]
	b.conversationStates[conversationID] = max(lastSequenceNumber, sequenceNumber)
}
