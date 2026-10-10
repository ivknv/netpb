package common

import (
	"encoding/binary"
	"encoding/hex"

	"github.com/ivknv/netpb/pkg/database"
	"github.com/ivknv/netpb/pkg/types"
	"github.com/zeebo/xxh3"
)

// Hashable chunk data
type HashableChunk struct {
	Slot              types.Slot
	Sender            types.Sender
	Receiver          types.Receiver
	Data              string
	EndOfMessage      bool
	EndOfStream       bool
	EndOfConversation bool
}

// MakeHashableChunk creates a [HashableChunk] instance from a [database.Chunk].
func MakeHashableChunk(chunk database.Chunk) HashableChunk {
	return HashableChunk{
		Slot:              chunk.Slot,
		Sender:            chunk.Sender,
		Receiver:          chunk.Receiver,
		Data:              chunk.Data,
		EndOfMessage:      chunk.EndOfMessage,
		EndOfStream:       chunk.EndOfStream,
		EndOfConversation: chunk.EndOfConversation,
	}
}

// ComputeChunkHash computes a chunk hash that is derived from the previous
// hash and the provided next chunk. The resulting hash represents the
// concatenation of the previous state (represented by lastHash) and the next
// chunk. Hashed chunk is assumed to be valid, the function does not verify
// it in any way.
//
// The hash is derived using 128-bit xxh3 as the underlying hashing function
// from the following chunk fields (in addition to the previous hash):
// 1) Slot;
// 2) Sender;
// 3) Receiver;
// 4) Data;
// 5) EndOfMessage;
// 6) EndOfStream;
// 7) EndOfConversation.
//
// Both lastHash and the new computed hash are hex encoded. lastHash can be
// empty (which represents the initial state).
//
// The returned hash (hex encoded) is always 32 characters long.
func ComputeChunkHash(lastHash string, chunk HashableChunk) string {
	h := xxh3.New128()
	prefix := [36]byte{}

	// 1) Encode fixed-size data into a buffer for hashing in a single call.
	prefix[0] = uint8(len(lastHash))
	binary.LittleEndian.PutUint64(prefix[1:], uint64(len(chunk.Sender)))
	binary.LittleEndian.PutUint64(prefix[9:], uint64(len(chunk.Receiver)))
	binary.LittleEndian.PutUint64(prefix[17:], uint64(len(chunk.Data)))

	binary.LittleEndian.PutUint64(prefix[25:], uint64(chunk.Slot))

	if chunk.EndOfMessage {
		prefix[33] = 1
	}

	if chunk.EndOfStream {
		prefix[34] = 1
	}

	if chunk.EndOfConversation {
		prefix[35] = 1
	}

	_, _ = h.Write(prefix[:])

	// 2) Hash the strings. This is effectively length-prefixed because we
	// previously included all the string lengths in the hash.
	_, _ = h.WriteString(lastHash)
	_, _ = h.WriteString(string(chunk.Sender))
	_, _ = h.WriteString(string(chunk.Receiver))
	_, _ = h.WriteString(chunk.Data)

	sum := h.Sum128().Bytes()
	return hex.EncodeToString(sum[:])
}
