package replaytests

import (
	"iter"

	"github.com/ivknv/netpb/pkg/database"
	"github.com/ivknv/netpb/pkg/types"
)

type ConversationMap struct {
	conversations map[types.ConversationID]*ConversationEntry
}

type ConversationEntry struct {
	Slots map[types.Slot][]*database.Chunk
	Peer1 types.PeerName
	Peer2 types.PeerName
}

func NewConversationMap() ConversationMap {
	conversationMap := ConversationMap{
		conversations: make(map[types.ConversationID]*ConversationEntry),
	}

	return conversationMap
}

func (m ConversationMap) AddChunk(chunk *database.Chunk) {
	entry, ok := m.conversations[types.ConversationID(chunk.StreamID)]
	if !ok {
		entry = &ConversationEntry{Slots: make(map[types.Slot][]*database.Chunk)}
		entry.Peer1 = types.PeerName(chunk.Sender)
		entry.Peer2 = types.PeerName(chunk.Receiver)

		if entry.Peer1 > entry.Peer2 {
			entry.Peer1, entry.Peer2 = entry.Peer2, entry.Peer1
		}

		m.conversations[types.ConversationID(chunk.StreamID)] = entry
	}

	entry.Slots[chunk.Slot] = append(entry.Slots[chunk.Slot], chunk)
}

func (m ConversationMap) ConversationCount() int {
	return len(m.conversations)
}

func (m ConversationMap) Conversations() iter.Seq2[types.ConversationID, ConversationEntry] {
	return func(yield func(types.ConversationID, ConversationEntry) bool) {
		for id, entry := range m.conversations {
			if !yield(id, *entry) {
				return
			}
		}
	}
}
