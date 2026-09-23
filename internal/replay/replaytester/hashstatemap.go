package replaytester

import "github.com/ivknv/netpb/pkg/types"

type hashStateMap struct {
	states map[types.ConversationReplayID]map[types.Slot]string
}

func newHashStateMap() hashStateMap {
	return hashStateMap{
		states: make(map[types.ConversationReplayID]map[types.Slot]string),
	}
}

func (m *hashStateMap) UpdateSlot(replayID types.ConversationReplayID, slot types.Slot, currentHash string) {
	replayState, ok := m.states[replayID]
	if !ok {
		replayState = make(map[types.Slot]string)
		m.states[replayID] = replayState
	}

	replayState[slot] = currentHash
}

func (m *hashStateMap) GetCurrentHash(replayID types.ConversationReplayID, slot types.Slot) string {
	replayState, ok := m.states[replayID]
	if !ok {
		return ""
	}

	return replayState[slot]
}

func (m *hashStateMap) GetActiveSlots(replayID types.ConversationReplayID) map[types.Slot]string {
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
