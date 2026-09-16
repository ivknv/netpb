package internal

import (
	"fmt"
	"iter"

	"github.com/ivknv/netpb/pkg/database"
	"github.com/ivknv/netpb/pkg/types"
)

// StateTracker is a component of [ChunkBroker] that keeps track of the current
// state for each conversation replay and its stream slots, this includes basic
// subscription management as well.
type StateTracker struct {
	replayStates map[types.ConversationReplayID]*internalConversationState

	// This an index of subscriptions that are looking for the first chunk
	// in the stream and might have no routes assigned to them.
	unassignedSubs map[types.Slot]map[types.ConversationReplayID]struct{}

	lastReplayID types.ConversationReplayID
}

type internalConversationState struct {
	ConversationState
	Slots            map[types.Slot]*SlotState
	PreviousSwitches map[types.ConversationID]struct{}
}

// ConversationState represents the current state of a conversation replay
// (not including the states of its individual stream slots).
type ConversationState struct {
	// If true, conversation replay has been closed by the subscriber. This
	// alone does not mean the conversation state is no longer needed (it may
	// be needed to drain some of the chunks due to rerouting).
	Closed bool

	// If true, conversation replay has received a chunk with
	// EndOfConversation=true. If both Closed and EndOfConversation are set to
	// true, the conversation replay definitely cannot participate in flow of
	// chunks any more. Only in that case can the state associated with the
	// conversation replay be safely removed from the map.
	EndOfConversation bool
}

func newInternalConversationState() internalConversationState {
	return internalConversationState{Slots: make(map[types.Slot]*SlotState)}
}

// SlotState represents the current state of a conversation replay's stream slot.
type SlotState struct {
	CurrentHash     string                // Current stream hash (represents current state)
	LastMsgNumber   int64                 // Last message number that was received
	LastChunkNumber int64                 // Last chunk number that was received
	Closed          bool                  // If true, the slot does not expect any more chunks
	Subscription    *InternalSubscription // Active subscription (nil if no active subscription)
}

// NewSlotState creates a new [SlotState] instance.
func NewSlotState() SlotState {
	return SlotState{LastMsgNumber: -1}
}

// NewStateTracker creates a new [StateTracker] instance.
func NewStateTracker() StateTracker {
	return StateTracker{
		replayStates:   make(map[types.ConversationReplayID]*internalConversationState),
		unassignedSubs: make(map[types.Slot]map[types.ConversationReplayID]struct{}),
	}
}

// GetSlotState returns a copy of the slot state for the given replay ID and
// slot number. If the slot state does not exist, returns nil.
func (t *StateTracker) GetSlotState(replayID types.ConversationReplayID, slot types.Slot) *SlotState {
	slotState := t.getSlotStateDirect(replayID, slot)
	if slotState == nil {
		return nil
	}

	return new(*slotState)
}

// CheckIfSwappedBefore returns true if replayID has previously been switched to
// and had conversationID assigned to. If so, conversation switching must not
// be done with provided conversationID as it may cause a loop.
func (t *StateTracker) HasSwitchedBefore(
	replayID types.ConversationReplayID,
	conversationID types.ConversationID,
) bool {
	state, ok := t.replayStates[replayID]
	if !ok {
		panic(fmt.Errorf("replayID=%v does not exist", replayID))
	}

	if state.PreviousSwitches == nil {
		return false
	}

	_, ok = state.PreviousSwitches[conversationID]
	return ok
}

// RecordSwitch records that a conversation switch has occurred that involves
// replayID and conversationID. This method should be used to avoid conversation
// switching loops.
func (t *StateTracker) RecordSwitch(replayID types.ConversationReplayID, conversationID types.ConversationID) {
	state, ok := t.replayStates[replayID]
	if !ok {
		panic(fmt.Errorf("replayID=%v does not exist", replayID))
	}

	if state.PreviousSwitches == nil {
		state.PreviousSwitches = make(map[types.ConversationID]struct{})
	}

	state.PreviousSwitches[conversationID] = struct{}{}
}

// TotalSubscriptionCount returns the total number of active subscriptions.
func (t *StateTracker) TotalSubscriptionCount() int {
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
func (t *StateTracker) GetActiveSlots(replayID types.ConversationReplayID) iter.Seq2[types.Slot, SlotState] {
	return func(yield func(types.Slot, SlotState) bool) {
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
func (t *StateTracker) UpdateSlot(
	replayID types.ConversationReplayID,
	slot types.Slot,
	update func(currentState SlotState, conversationState ConversationState) (SlotState, ConversationState),
) (*SlotState, *ConversationState) {
	conversationState, ok := t.replayStates[replayID]
	if !ok {
		return nil, nil
	}

	oldState, ok := conversationState.Slots[slot]
	if !ok {
		oldState = new(NewSlotState())
		oldState.Closed = conversationState.Closed
	}

	newState, newConversationState := update(*oldState, conversationState.ConversationState)
	conversationState.Slots[slot] = new(newState)
	conversationState.ConversationState = newConversationState

	if newState.CurrentHash == "" && newState.Subscription != nil && !newState.Closed {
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

	return &newState, &newConversationState
}

// AddConversation adds a new conversation replay and returns its ID.
func (t *StateTracker) AddConversation() types.ConversationReplayID {
	t.lastReplayID++
	t.replayStates[t.lastReplayID] = new(newInternalConversationState())

	return t.lastReplayID
}

// DeleteConversation deletes all state associated with the specified replay ID.
func (t *StateTracker) DeleteConversation(replayID types.ConversationReplayID) {
	state, ok := t.replayStates[replayID]
	if !ok {
		return
	}

	for slot, slotState := range state.Slots {
		if slotState.Subscription != nil {
			slotState.Subscription.Cancel()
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

// CloseConversation marks the conversation replay as closed and propagates
// this to all the slot states as well.
//
// Returns true if the conversation replay's state can be safely deleted from
// the map.
func (t *StateTracker) CloseConversation(replayID types.ConversationReplayID) bool {
	state, ok := t.replayStates[replayID]
	if !ok {
		panic(fmt.Errorf("replayID=%v does not exist", replayID))
	}

	state.Closed = true

	for _, slotState := range state.Slots {
		slotState.Closed = true
	}

	return state.EndOfConversation
}

// FindSubscription finds the first subscription that matches the chunk based
// on the subscription trigger and slot's current stream hash.
// If successful, returns the matching replay ID and a copy of its slot state.
// Otherwise, returns 0 and nil.
func (t *StateTracker) FindSubscription(chunk *database.Chunk) (types.ConversationReplayID, *SlotState) {
	subsWithoutRoutes, ok := t.unassignedSubs[chunk.Slot]
	if !ok {
		return 0, nil
	}
	for replayID, _ := range subsWithoutRoutes {
		slotState := t.getSlotStateDirect(replayID, chunk.Slot)
		if slotState == nil || slotState.Subscription == nil || slotState.Closed {
			continue
		}

		if slotState.Subscription.Trigger().Check(chunk) {
			return replayID, new(*slotState)
		}
	}

	return 0, nil
}

// CancelSubscription cancels the subscription for the given replay ID and slot.
func (t *StateTracker) CancelSubscription(replayID types.ConversationReplayID, slot types.Slot) {
	state, ok := t.replayStates[replayID]
	if !ok {
		return
	}

	slotState, ok := state.Slots[slot]
	if !ok {
		return
	}

	if slotState.Subscription != nil {
		slotState.Subscription.Cancel()
		slotState.Subscription = nil
	}
}

func (t *StateTracker) getSlotStateDirect(replayID types.ConversationReplayID, slot types.Slot) *SlotState {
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
