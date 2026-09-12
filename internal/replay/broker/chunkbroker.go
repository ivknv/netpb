package broker

import (
	"context"
	"fmt"
	"iter"
	"slices"
	"sync"
	"sync/atomic"

	"github.com/ivknv/netpb/internal/replay/broker/internal"
	"github.com/ivknv/netpb/pkg/database"
	"github.com/ivknv/netpb/pkg/types"
)

// ChunkBroker is the component responsible for delivering the replayed chunks
// from the dispatcher to the appropriate conversation/stream replays. It uses
// stream hashes ([database.Chunk.PreviousHash] and [database.Chunk.HashSoFar])
// and subscription triggers (supplied by the subscribers) to determine which
// replay ID is the correct recipient for the given chunk.
type ChunkBroker struct {
	mutex sync.Mutex

	stateTracker internal.StateTracker
	router       internal.ConversationRouter

	bufferedChunk         *database.Chunk
	publisherNotification chan struct{}

	hedgeHelper *internal.HedgeHelper

	queryFunc ChunkQueryFunc
	conversationQueryFunc ConversationQueryFunc
	checkStateFunc CheckStateQueryFunc

	replayQueue []types.ConversationID
	conversationStates map[types.ConversationID]types.SequenceNumber

	switchingEnabled atomic.Bool
}

// ChunkQueryFunc is a function that should check if the chunk matching the
// current conversation state and subscription trigger (unless it's nil) exists
// in the database. It must return the sequence number of the matching chunk if
// it exists or 0 otherwise.
//
// currentHashes is a map of current stream hashes for each slot at the moment
// of the query. minSequenceNumber is the minimum acceptable sequence number for
// the matching chunk.
type ChunkQueryFunc func(
	ctx context.Context,
	currentHashes map[types.Slot]string,
	minSequenceNumber types.SequenceNumber,
	trigger *internal.SubscriptionTrigger,
) (*database.Chunk, error)


// ConversationQueryFunc is a function that reads the conversation chunks from
// the database up until it hits the end of conversation.
type ConversationQueryFunc func(
	ctx context.Context,
	conversationID types.ConversationID,
) iter.Seq2[*database.Chunk, error]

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
		stateTracker:          internal.NewStateTracker(),
		router:                internal.NewConversationRouter(),
		publisherNotification: make(chan struct{}, 1),
		hedgeHelper:           internal.NewHedgeHelper(),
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

// HedgeHelper returns the broker's [HedgeHelper] instance. This method exists
// primarily for testing.
func (b *ChunkBroker) HedgeHelper() *internal.HedgeHelper {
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

func (b *ChunkBroker) endConversationReplay(replayID types.ConversationReplayID) {
	b.mutex.Lock()
	defer b.mutex.Unlock()

	conversationID := b.router.GetConversationID(replayID)

	if b.stateTracker.CloseConversation(replayID) {
		b.stateTracker.DeleteConversation(replayID)
		b.router.DeleteRoute(replayID)
		delete(b.conversationStates, conversationID)
	}

	// Notify publisher due to possible route changes
	notify := b.bufferedChunk != nil &&
		types.ConversationID(b.bufferedChunk.StreamID) == conversationID

	if notify {
		select {
		case b.publisherNotification <- struct{}{}:
		default:
		}
	}
}

func (b *ChunkBroker) sendChunk(ctx context.Context, chunk database.Chunk) error {
	for {
		success, err := b.sendChunkImpl(ctx, chunk)
		if err != nil {
			return err
		}

		if success {
			b.updateLastSentSequenceNumber(types.ConversationID(chunk.StreamID), chunk.SequenceNumber)
			return nil
		}

		for len(b.replayQueue) > 0 {
			conversationID := b.replayQueue[len(b.replayQueue) - 1]

			lastSequenceNumber := b.getLastSentSequenceNumber(conversationID)
			failed := false

			for chunk, err := range b.conversationQueryFunc(ctx, conversationID) {
				if err != nil {
					return err
				}

				if chunk.SequenceNumber > lastSequenceNumber {
					break
				}

				success, err := b.sendChunkImpl(ctx, *chunk)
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
					len(b.replayQueue) - 1,
					len(b.replayQueue),
				)
			}
		}
	}
}

func (b *ChunkBroker) sendChunkImpl(ctx context.Context, chunk database.Chunk) (bool, error) {
	for {
		var replayID types.ConversationReplayID
		var slotState *internal.SlotState
		var sub *internal.InternalSubscription
		routeMismatch := false

		func() {
			b.mutex.Lock()
			defer b.mutex.Unlock()

			replayID = b.router.GetReplayID(types.ConversationID(chunk.StreamID))
			if replayID != 0 {
				slotState = b.stateTracker.GetSlotState(replayID, chunk.Slot)

				if slotState != nil {
					sub = slotState.Subscription
					routeMismatch = slotState.Closed ||
						slotState.CurrentHash != chunk.PreviousHash ||
						(sub != nil && !sub.Trigger().Check(&chunk))
				}
			} else {
				replayID, slotState = b.stateTracker.FindSubscription(&chunk)

				if slotState != nil {
					sub = slotState.Subscription
					b.router.SetRoute(replayID, types.ConversationID(chunk.StreamID))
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
		}

		if routeMismatch && b.SwitchingEnabled() {
			// Find the chunk that the subscriber expected instead of what was sent
			hashes := b.getCurrentHashes(replayID)
			minSequenceNumber := max(b.hedgeHelper.LastSequenceNumber(), chunk.SequenceNumber) + 1

			var trigger *SubscriptionTrigger
			if sub != nil {
				trigger = new(sub.Trigger())
			}

			for {
				expectedChunk, err := b.queryFunc(ctx, hashes, minSequenceNumber, trigger)
				if err != nil {
					return false, err
				}

				if expectedChunk != nil && expectedChunk.StreamID != chunk.StreamID {
					var otherReplayID types.ConversationReplayID

					// We found the expected chunk, we have to update the routes accordingly
					func() {
						b.mutex.Lock()
						defer b.mutex.Unlock()

						otherReplayID = b.router.GetReplayID(types.ConversationID(expectedChunk.StreamID))
					}()

					if otherReplayID != 0 {
						// The expected chunk is routed to a different replay ID.
						// We may be able to swap the routes if other replay ID
						// is in a compatible state.
						canSwap, err := b.checkStateFunc(
							ctx,
							types.ConversationID(chunk.StreamID),
							b.getCurrentHashes(otherReplayID),
						)
						if err != nil {
							return false, err
						}

						func() {
							b.mutex.Lock()
							defer b.mutex.Unlock()

							// Detect possible swap loops. If there has already
							// been a swap with this conversation ID in the
							// past, that's a loop.
							canSwap = canSwap &&
								!b.stateTracker.HasSwitchedBefore(
									otherReplayID,
									types.ConversationID(chunk.StreamID),
								)
						}()

						if !canSwap {
							minSequenceNumber = expectedChunk.SequenceNumber + 1
							continue
						}

						func () {
							b.mutex.Lock()
							defer b.mutex.Unlock()

							b.router.SwapRoutes(replayID, otherReplayID)
							b.stateTracker.RecordSwitch(otherReplayID, types.ConversationID(chunk.StreamID))
						}()

						// We have to replay both conversations to let both
						// replays catch up.
						b.replayQueue = append(b.replayQueue, types.ConversationID(expectedChunk.StreamID))
						b.replayQueue = append(b.replayQueue, types.ConversationID(chunk.StreamID))
					} else {
						// The expected chunk is not routed to any other replay,
						// we can just take it.
						func () {
							b.mutex.Lock()
							defer b.mutex.Unlock()

							b.router.SetRoute(replayID, types.ConversationID(expectedChunk.StreamID))
						}()

						// We have to replay the conversation, since it was
						// meant for some other subscriber.
						b.replayQueue = append(b.replayQueue, types.ConversationID(chunk.StreamID))
					}
				} else {
					// The "correct" chunk doesn't appear to exist, the mismatch
					// cannot be resolved.

					return false, fmt.Errorf("%w: SequenceNumber=%v", ErrUndeliverable, chunk.SequenceNumber)
				}

				return false, nil
			}
		} else if routeMismatch {
			return false, fmt.Errorf("%w: SequenceNumber=%v", ErrUndeliverable, chunk.SequenceNumber)
		}

		if sub != nil {
			select {
			case sub.ChunkChannel() <- chunk:
				select {
				case <-sub.AcceptChannel():
					b.closeSubscription(replayID, &chunk, sub)
					b.hedgeHelper.OnChunkSent(&chunk, replayID)
					return true, nil
				case <-sub.CancelChannel():
					continue
				case <-ctx.Done():
					return false, context.Cause(ctx)
				}
			case <-sub.CancelChannel():
				continue
			case <-ctx.Done():
				return false, context.Cause(ctx)
			}
		}

		if err := b.waitForSubscription(ctx); err != nil {
			return false, err
		}
	}
}

func (b *ChunkBroker) closeSubscription(
	replayID types.ConversationReplayID,
	chunk *database.Chunk,
	sub *internal.InternalSubscription,
) {
	b.mutex.Lock()
	defer b.mutex.Unlock()

	_, conversationState := b.stateTracker.UpdateSlot(
		replayID,
		chunk.Slot,
		func(s internal.SlotState, c internal.ConversationState) (internal.SlotState, internal.ConversationState) {
			// Avoid overwriting a different subscription
			if s.Subscription == sub {
				s.Subscription = nil
			}

			s.CurrentHash = chunk.HashSoFar
			s.LastMsgNumber = chunk.MsgNumber
			s.LastChunkNumber = chunk.ChunkNumber
			c.EndOfConversation = chunk.EndOfConversation

			return s, c
		},
	)

	if conversationState == nil {
		panic(fmt.Errorf("replayID=%v does not exist", replayID))
	}

	if conversationState.EndOfConversation && conversationState.Closed {
		b.stateTracker.DeleteConversation(replayID)
		b.router.DeleteRoute(replayID)
		delete(b.conversationStates, types.ConversationID(chunk.StreamID))
	}
}

func (b *ChunkBroker) cancelSubscription(replayID types.ConversationReplayID, slot types.Slot) {
	b.mutex.Lock()
	defer b.mutex.Unlock()

	b.stateTracker.CancelSubscription(replayID, slot)
}

func (b *ChunkBroker) closeSlot(replayID types.ConversationReplayID, slot types.Slot) {
	b.mutex.Lock()
	defer b.mutex.Unlock()

	_, _ = b.stateTracker.UpdateSlot(
		replayID,
		slot,
		func(s internal.SlotState, c internal.ConversationState) (internal.SlotState, internal.ConversationState) {
			s.Closed = true
			return s, c
		},
	)

	currentConversationID := b.router.GetConversationID(replayID)
	notify := b.bufferedChunk != nil &&
		types.ConversationID(b.bufferedChunk.StreamID) == currentConversationID &&
		b.bufferedChunk.Slot == slot

	if notify {
		select {
		case b.publisherNotification <- struct{}{}:
		default:
		}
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
) *internal.InternalSubscription {
	b.mutex.Lock()
	defer b.mutex.Unlock()

	slotSub := internal.NewInternalSubscription(trigger)
	newState, _ := b.stateTracker.UpdateSlot(
		replayID,
		trigger.Slot,
		func(s internal.SlotState, c internal.ConversationState) (internal.SlotState, internal.ConversationState) {
			s.Subscription = slotSub
			return s, c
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
			notify = (types.ConversationID(b.bufferedChunk.StreamID) == conversationID)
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
