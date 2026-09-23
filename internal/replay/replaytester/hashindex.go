package replaytester

import (
	"github.com/ivknv/netpb/pkg/database"
	"github.com/ivknv/netpb/pkg/types"
)

type hashIndex struct {
	hash2Conversation map[hashIndexKey]map[types.ConversationID]*database.Chunk
}

type hashIndexKey struct {
	Slot  types.Slot
	Peer1 types.PeerName
	Peer2 types.PeerName
	Hash  string
}

func newHashIndexKey(slot types.Slot, peer1 types.PeerName, peer2 types.PeerName, hash string) hashIndexKey {
	if peer1 > peer2 {
		peer1, peer2 = peer2, peer1
	}

	return hashIndexKey{Slot: slot, Peer1: peer1, Peer2: peer2, Hash: hash}
}

func newHashIndex() hashIndex {
	return hashIndex{
		hash2Conversation: make(map[hashIndexKey]map[types.ConversationID]*database.Chunk),
	}
}

func (i *hashIndex) GetChunkByHash(key hashIndexKey, filter func(*database.Chunk) bool) (*database.Chunk, bool) {
	chunks, ok := i.hash2Conversation[key]
	if !ok {
		return nil, false
	}

	for _, chunk := range chunks {
		if filter(chunk) {
			return chunk, true
		}
	}

	return nil, false
}

func (i *hashIndex) DeleteChunk(key hashIndexKey, sequenceNumber types.SequenceNumber) {
	chunks, ok := i.hash2Conversation[key]
	if !ok {
		return
	}

	for id, chunk := range chunks {
		if chunk.SequenceNumber != sequenceNumber {
			continue
		}

		delete(chunks, id)
		if len(chunks) == 0 {
			delete(i.hash2Conversation, key)
		}
		return
	}
}

func (i *hashIndex) AddChunk(key hashIndexKey, chunk *database.Chunk) {
	chunks, ok := i.hash2Conversation[key]
	if !ok {
		chunks = make(map[types.ConversationID]*database.Chunk)
		i.hash2Conversation[key] = chunks
	}

	chunks[types.ConversationID(chunk.StreamID)] = chunk
}

func (i *hashIndex) Len() int {
	return len(i.hash2Conversation)
}
