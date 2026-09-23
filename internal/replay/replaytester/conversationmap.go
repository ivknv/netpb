package replaytester

import (
	"iter"

	"github.com/ivknv/netpb/pkg/database"
	"github.com/ivknv/netpb/pkg/types"
)

type conversationMap struct {
	conversations map[types.ConversationID]*conversationEntry
}

type conversationEntry struct {
	Slots map[types.Slot][]*database.Chunk
	Peer1 types.PeerName
	Peer2 types.PeerName
}

func newConversationMap() conversationMap {
	conversationMap := conversationMap{
		conversations: make(map[types.ConversationID]*conversationEntry),
	}

	return conversationMap
}

func (m conversationMap) AddChunk(chunk *database.Chunk) {
	entry, ok := m.conversations[types.ConversationID(chunk.StreamID)]
	if !ok {
		entry = &conversationEntry{Slots: make(map[types.Slot][]*database.Chunk)}
		entry.Peer1 = types.PeerName(chunk.Sender)
		entry.Peer2 = types.PeerName(chunk.Receiver)

		if entry.Peer1 > entry.Peer2 {
			entry.Peer1, entry.Peer2 = entry.Peer2, entry.Peer1
		}

		m.conversations[types.ConversationID(chunk.StreamID)] = entry
	}

	entry.Slots[chunk.Slot] = append(entry.Slots[chunk.Slot], chunk)
}

func (m conversationMap) ConversationCount() int {
	return len(m.conversations)
}

func (m conversationMap) Conversations() iter.Seq2[types.ConversationID, conversationEntry] {
	return func(yield func(types.ConversationID, conversationEntry) bool) {
		for id, entry := range m.conversations {
			if !yield(id, *entry) {
				return
			}
		}
	}
}
