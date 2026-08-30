package broker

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
	replayStates    map[types.ConversationReplayID]*conversationState
	hashLookupTable map[string]map[slotKey]struct{}
	lastReplayID    types.ConversationReplayID
}

type conversationState struct {
	Slots map[types.Slot]*SlotState
}

type slotKey struct {
	replayID types.ConversationReplayID
	slot     types.Slot
}

// SlotState represents the current state of a conversation replay's stream slot.
type SlotState struct {
	CurrentHash     string        // Current stream hash (represents current state)
	LastMsgNumber   int64         // Last message number that was received
	LastChunkNumber int64         // Last chunk number that was received
	Closed          bool          // If true, the slot does not expect any more chunks
	Subscription    *Subscription // Active subscription (nil if no active subscription)
}

// NewSlotState creates a new [SlotState] instance.
func NewSlotState() SlotState {
	return SlotState{LastMsgNumber: -1}
}

// NewStateTracker creates a new [StateTracker] instance.
func NewStateTracker() StateTracker {
	return StateTracker{
		replayStates:    make(map[types.ConversationReplayID]*conversationState),
		hashLookupTable: make(map[string]map[slotKey]struct{}),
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
// must return the new modified state. Returns a copy of the new slot state.
func (t *StateTracker) UpdateSlot(
	replayID types.ConversationReplayID,
	slot types.Slot,
	update func(currentState SlotState) SlotState,
) SlotState {
	state, ok := t.replayStates[replayID]
	if !ok {
		panic(fmt.Errorf("replayID=%v does not exist", replayID))
	}

	oldState, ok := state.Slots[slot]
	if !ok {
		oldState = new(NewSlotState())
	}

	if hashIndex, ok := t.hashLookupTable[oldState.CurrentHash]; ok {
		delete(hashIndex, slotKey{replayID: replayID, slot: slot})

		if len(hashIndex) == 0 {
			delete(t.hashLookupTable, oldState.CurrentHash)
		}
	}

	newState := new(update(*oldState))
	state.Slots[slot] = newState

	hashIndex, ok := t.hashLookupTable[newState.CurrentHash]
	if !ok {
		hashIndex = make(map[slotKey]struct{})
		t.hashLookupTable[newState.CurrentHash] = hashIndex
	}

	hashIndex[slotKey{replayID: replayID, slot: slot}] = struct{}{}

	return *newState
}

// AddConversation adds a new conversation replay and returns its ID.
func (t *StateTracker) AddConversation() types.ConversationReplayID {
	t.lastReplayID++
	t.replayStates[t.lastReplayID] = &conversationState{Slots: make(map[types.Slot]*SlotState)}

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
			slotState.Subscription.Close()
		}

		hashIndex, ok := t.hashLookupTable[slotState.CurrentHash]
		if ok {
			delete(hashIndex, slotKey{replayID: replayID, slot: slot})

			if len(hashIndex) == 0 {
				delete(t.hashLookupTable, slotState.CurrentHash)
			}
		}
	}

	delete(t.replayStates, replayID)
}

// FindSubscription finds the first subscription that matches the chunk based
// on the subscription trigger and slot's current stream hash.
// If successful, returns the matching replay ID and a copy of its slot state.
// Otherwise, returns 0 and nil.
func (t *StateTracker) FindSubscription(chunk *database.Chunk) (types.ConversationReplayID, *SlotState) {
	hashIndex, ok := t.hashLookupTable[chunk.PreviousHash]
	if !ok {
		return 0, nil
	}

	for key := range hashIndex {
		slotState := t.getSlotStateDirect(key.replayID, key.slot)
		if slotState.Subscription == nil || slotState.Closed {
			continue
		}

		if slotState.Subscription.Trigger().Check(chunk) {
			return key.replayID, new(*slotState)
		}
	}

	return 0, nil
}

// CancelSubscription cancels the subscription for the given replay ID and slot.
func (t *StateTracker) CancelSubscription(replayID types.ConversationReplayID, slot types.Slot) {
	slotState := t.getSlotStateDirect(replayID, slot)
	if slotState != nil && slotState.Subscription != nil {
		slotState.Subscription.Close()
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
