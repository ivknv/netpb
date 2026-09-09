package replaytests

import "github.com/ivknv/netpb/pkg/types"

type HashStateMap struct {
	states map[types.ConversationReplayID]map[types.Slot]string
}

func NewHashStateMap() HashStateMap {
	return HashStateMap{
		states: make(map[types.ConversationReplayID]map[types.Slot]string),
	}
}

func (m *HashStateMap) UpdateSlot(replayID types.ConversationReplayID, slot types.Slot, currentHash string) {
	replayState, ok := m.states[replayID]
	if !ok {
		replayState = make(map[types.Slot]string)
		m.states[replayID] = replayState
	}

	replayState[slot] = currentHash
}

func (m *HashStateMap) GetCurrentHash(replayID types.ConversationReplayID, slot types.Slot) string {
	replayState, ok := m.states[replayID]
	if !ok {
		return ""
	}

	return replayState[slot]
}

func (m *HashStateMap) GetActiveSlots(replayID types.ConversationReplayID) map[types.Slot]string {
	result := make(map[types.Slot]string)

	replayState, ok := m.states[replayID]
	if !ok {
		return result
	}

	for slot, state := range replayState {
		if state == "" {
			continue
		}

		result[slot] = state
	}

	return result
}
