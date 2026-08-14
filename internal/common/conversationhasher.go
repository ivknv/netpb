package common

import (
	"encoding/binary"
	"encoding/hex"
	"slices"
	"sort"

	"github.com/ivknv/netpb/pkg/types"
	"github.com/zeebo/xxh3"
)

// [ConversationHasher] produces hashes that represent the current conversation
// state. The hashes are resilient to arbitrary stream interleaving. The
// conversation hash is produced by hashing the current hashes of each stream
// in the conversation.
//
// Stream hashes are sorted by slot number, which is what makes the resulting
// conversation hash resilient to stream interleaving. Stream hashes are
// prefixed by their corresponding slot numbers. If the stream has not been
// started, its hash should not be included.
type ConversationHasher struct {
	hashes map[types.Slot]string
	slots []types.Slot
	hasher *xxh3.Hasher128
	started bool
}

// NewConversationHasher creates a new conversation hasher instance.
func NewConversationHasher() *ConversationHasher {
	return &ConversationHasher{
		hashes: make(map[types.Slot]string),
		hasher: xxh3.New128(),
	}
}

// UpdateSlot updates the stream's hash at the specified slot. The hash is
// expected to be hex encoded.
func (h *ConversationHasher) UpdateSlot(slot types.Slot, hash string) {
	slotIndex := sort.Search(len(h.slots), func(i int) bool {
		return h.slots[i] >= slot
	})

	if slotIndex >= len(h.slots) || h.slots[slotIndex] != slot {
		h.slots = slices.Insert(h.slots, slotIndex, slot)
	}

	h.hashes[slot] = hash
	h.started = true
}

// Sum appends the current hash to buf and returns the resulting slice.
// If the hasher is in the initial state, the resulting hash will be an empty
// string.
func (h *ConversationHasher) Sum(buf []byte) []byte {
	if !h.started {
		return buf
	}

	h.hasher.Reset()

	for _, slot := range h.slots {
		binary.Write(h.hasher, binary.LittleEndian, slot)
		_, _ = h.hasher.WriteString(h.hashes[slot])
	}

	return h.hasher.Sum(buf)
}

// HexSum returns the current hash sum as a hex-encoded string.
// If the hasher is in the initial state, the resulting hash will be an empty
// string.
func (h *ConversationHasher) HexSum() string {
	return hex.EncodeToString(h.Sum(nil))
}
