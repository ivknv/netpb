package replaytests

import (
	"github.com/ivknv/netpb/pkg/database"
	"github.com/ivknv/netpb/pkg/types"
)

type HashIndex struct {
	hash2Conversation map[HashIndexKey]map[types.ConversationID]*database.Chunk
}

type HashIndexKey struct {
	Slot  types.Slot
	Peer1 types.PeerName
	Peer2 types.PeerName
	Hash  string
}

func NewHashIndexKey(slot types.Slot, peer1 types.PeerName, peer2 types.PeerName, hash string) HashIndexKey {
	if peer1 > peer2 {
		peer1, peer2 = peer2, peer1
	}

	return HashIndexKey{Slot: slot, Peer1: peer1, Peer2: peer2, Hash: hash}
}

func NewHashIndex() HashIndex {
	return HashIndex{
		hash2Conversation: make(map[HashIndexKey]map[types.ConversationID]*database.Chunk),
	}
}

func (i *HashIndex) GetChunkByHash(key HashIndexKey, filter func(database.Chunk) bool) (*database.Chunk, bool) {
	chunks, ok := i.hash2Conversation[key]
	if !ok {
		return nil, false
	}

	for _, chunk := range chunks {
		if filter(*chunk) {
			return chunk, true
		}
	}

	return nil, false
}

func (i *HashIndex) DeleteChunk(key HashIndexKey, sequenceNumber types.SequenceNumber) {
	chunks, ok := i.hash2Conversation[key]
	if !ok {
		return
	}

	for id, chunk := range chunks {
		if chunk.SequenceNumber != sequenceNumber {
			continue
		}

		delete(chunks, id)
		return
	}
}

func (i *HashIndex) AddChunk(key HashIndexKey, chunk database.Chunk) {
	chunks, ok := i.hash2Conversation[key]
	if !ok {
		chunks = make(map[types.ConversationID]*database.Chunk)
		i.hash2Conversation[key] = chunks
	}

	chunks[types.ConversationID(chunk.StreamID)] = &chunk
}
