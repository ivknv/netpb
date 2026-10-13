package broker

import (
	"fmt"
	"iter"

	"github.com/ivknv/netpb/pkg/types"
)

// stateTracker is a component of [ChunkBroker] that keeps track of the current
// state for each conversation replay and its stream slots, this includes basic
// subscription management as well.
type stateTracker struct {
	replayStates map[types.ConversationReplayID]*internalConversationState

	// This an index of subscriptions that are looking for the first chunk
	// in the stream and might have no routes assigned to them.
	unassignedSubs map[types.Slot]map[types.ConversationReplayID]struct{}

	lastReplayID types.ConversationReplayID
}

type internalConversationState struct {
	Slots            map[types.Slot]*internalSlotState
	PreviousSwitches map[types.SequenceNumber]struct{}
}

func newInternalConversationState() internalConversationState {
	return internalConversationState{Slots: make(map[types.Slot]*internalSlotState)}
}

// internalSlotState represents the current state of a conversation replay's stream slot.
type internalSlotState struct {
	CurrentHash     string                // Current stream hash (represents current state)
	LastMsgNumber   int64                 // Last message number that was received
	LastChunkNumber int64                 // Last chunk number that was received
	Subscription    *internalSubscription // Active subscription (nil if no active subscription)
}

// newSlotState creates a new [internalSlotState] instance.
func newSlotState() internalSlotState {
	return internalSlotState{LastMsgNumber: -1}
}

// newStateTracker creates a new [stateTracker] instance.
func newStateTracker() stateTracker {
	return stateTracker{
		replayStates:   make(map[types.ConversationReplayID]*internalConversationState),
		unassignedSubs: make(map[types.Slot]map[types.ConversationReplayID]struct{}),
	}
}

// GetSlotState returns a copy of the slot state for the given replay ID and
// slot number. If the slot state does not exist, returns nil.
func (t *stateTracker) GetSlotState(replayID types.ConversationReplayID, slot types.Slot) *internalSlotState {
	slotState := t.getSlotStateDirect(replayID, slot)
	if slotState == nil {
		return nil
	}

	return new(*slotState)
}

// HasSwitchedBefore returns true if replayID has previously been switched to
// and had sequenceNumber assigned to. If so, conversation switching must not
// be done with provided sequence number as it may cause a loop.
func (t *stateTracker) HasSwitchedBefore(
	replayID types.ConversationReplayID,
	sequenceNumber types.SequenceNumber,
) bool {
	state, ok := t.replayStates[replayID]
	if !ok {
		panic(fmt.Errorf("replayID=%v does not exist", replayID))
	}

	if state.PreviousSwitches == nil {
		return false
	}

	_, ok = state.PreviousSwitches[sequenceNumber]
	return ok
}

// RecordSwitch records that a conversation switch has occurred that involves
// replayID and sequenceNumber. This method should be used to avoid conversation
// switching loops.
func (t *stateTracker) RecordSwitch(replayID types.ConversationReplayID, sequenceNumber types.SequenceNumber) {
	state, ok := t.replayStates[replayID]
	if !ok {
		panic(fmt.Errorf("replayID=%v does not exist", replayID))
	}

	if state.PreviousSwitches == nil {
		state.PreviousSwitches = make(map[types.SequenceNumber]struct{})
	}

	state.PreviousSwitches[sequenceNumber] = struct{}{}
}

// TotalSubscriptionCount returns the total number of active subscriptions.
func (t *stateTracker) TotalSubscriptionCount() int {
	count := 0

	for _, state := range t.replayStates {
		for _, slotState := range state.Slots {
			if slotState.Subscription != nil {
				count++
			}
		}
	}

	return count
}

// GetActiveSlots returns an iterator over all active slot states for a given
// replay ID.
func (t *stateTracker) GetActiveSlots(replayID types.ConversationReplayID) iter.Seq2[types.Slot, internalSlotState] {
	return func(yield func(types.Slot, internalSlotState) bool) {
		state, ok := t.replayStates[replayID]
		if !ok {
			return
		}

		for slot, slotState := range state.Slots {
			if !yield(slot, *slotState) {
				break
			}
		}
	}
}

// UpdateSlot updates the slot state for the given replayID and slot number.
// Old state is replaced with the result of calling the update function, which
// must return the new modified state. Returns a copy of the new slot and
// conversation states.
func (t *stateTracker) UpdateSlot(
	replayID types.ConversationReplayID,
	slot types.Slot,
	update func(currentState internalSlotState) internalSlotState,
) *internalSlotState {
	conversationState, ok := t.replayStates[replayID]
	if !ok {
		return nil
	}

	oldState, ok := conversationState.Slots[slot]
	if !ok {
		oldState = new(newSlotState())
	}

	newState := update(*oldState)
	conversationState.Slots[slot] = new(newState)

	if newState.CurrentHash == "" && newState.Subscription != nil {
		index, ok := t.unassignedSubs[slot]
		if !ok {
			index = make(map[types.ConversationReplayID]struct{})
			t.unassignedSubs[slot] = index
		}

		index[replayID] = struct{}{}
	} else if oldState.Subscription != nil && oldState.CurrentHash == "" {
		if index, ok := t.unassignedSubs[slot]; ok {
			delete(index, replayID)

			if len(index) == 0 {
				delete(t.unassignedSubs, slot)
			}
		}
	}

	return &newState
}

// AddConversation adds a new conversation replay and returns its ID.
func (t *stateTracker) AddConversation() types.ConversationReplayID {
	t.lastReplayID++
	t.replayStates[t.lastReplayID] = new(newInternalConversationState())

	return t.lastReplayID
}

// DeleteConversation deletes all state associated with the specified replay ID.
func (t *stateTracker) DeleteConversation(replayID types.ConversationReplayID) {
	state, ok := t.replayStates[replayID]
	if !ok {
		return
	}

	for slot, slotState := range state.Slots {
		if slotState.Subscription != nil {
			slotState.Subscription.Cancel(ErrSubscriptionCanceled)
		}

		index, ok := t.unassignedSubs[slot]
		if ok {
			delete(index, replayID)

			if len(index) == 0 {
				delete(t.unassignedSubs, slot)
			}
		}
	}

	delete(t.replayStates, replayID)
}

// FindSubscription finds the first subscription that matches the chunk based
// on the subscription trigger and slot's current stream hash.
// If successful, returns the matching replay ID and a copy of its slot state.
// Otherwise, returns 0 and nil.
func (t *stateTracker) FindSubscription(chunk *types.Chunk) (types.ConversationReplayID, *internalSlotState) {
	subsWithoutRoutes, ok := t.unassignedSubs[chunk.Slot]
	if !ok {
		return 0, nil
	}
	for replayID := range subsWithoutRoutes {
		slotState := t.getSlotStateDirect(replayID, chunk.Slot)
		if slotState == nil || slotState.Subscription == nil {
			continue
		}

		if slotState.Subscription.Trigger().Check(chunk) {
			return replayID, new(*slotState)
		}
	}

	return 0, nil
}

// CancelSubscription cancels the subscription for the given replay ID and slot.
func (t *stateTracker) CancelSubscription(
	replayID types.ConversationReplayID,
	slot types.Slot,
	subscription *internalSubscription,
) {
	state, ok := t.replayStates[replayID]
	if !ok {
		return
	}

	slotState, ok := state.Slots[slot]
	if !ok {
		return
	}

	// Ensure we don't accidentally cancel a different subscription
	if slotState.Subscription == subscription {
		slotState.Subscription.Cancel(ErrSubscriptionCanceled)
		slotState.Subscription = nil
	}
}

func (t *stateTracker) getSlotStateDirect(replayID types.ConversationReplayID, slot types.Slot) *internalSlotState {
	state, ok := t.replayStates[replayID]
	if !ok {
		panic(fmt.Errorf("replayID=%v does not exist", replayID))
	}

	slotState, ok := state.Slots[slot]
	if !ok {
		return nil
	}

	return slotState
}
