package common

import (
	"strings"
	"testing"

	"github.com/ivknv/netpb/pkg/types"
)

type slotHash struct {
	slot types.Slot
	hash string
}

func conversationHash(updates []slotHash) string {
	h := NewConversationHasher()
	for _, u := range updates {
		h.UpdateSlot(u.slot, u.hash)
	}
	return h.HexSum()
}

func TestConversationHasherOrderIndependence(t *testing.T) {
	updates := []slotHash{
		{0, strings.Repeat("a", 32)},
		{1, strings.Repeat("b", 32)},
		{2, strings.Repeat("c", 32)},
	}
	shuffled := []slotHash{updates[2], updates[0], updates[1]}

	if conversationHash(updates) != conversationHash(shuffled) {
		t.Errorf("update order changed the conversation hash")
	}
}

func TestConversationHasherSlotsDistinguishStreams(t *testing.T) {
	hash := strings.Repeat("a", 32)

	if conversationHash([]slotHash{{0, hash}}) == conversationHash([]slotHash{{1, hash}}) {
		t.Errorf("different slots with the same stream hash produced identical conversation hashes")
	}

	hashA := conversationHash([]slotHash{
		{0, strings.Repeat("a", 32)},
		{1, strings.Repeat("b", 32)},
	})
	hashB := conversationHash([]slotHash{
		{0, strings.Repeat("b", 32)},
		{1, strings.Repeat("a", 32)},
	})
	if hashA == hashB {
		t.Errorf("swapped slot-to-hash assignments produced identical conversation hashes")
	}
}

func TestConversationHasherUpdateChangesHash(t *testing.T) {
	h := NewConversationHasher()
	h.UpdateSlot(0, strings.Repeat("a", 32))
	before := h.HexSum()

	h.UpdateSlot(0, strings.Repeat("b", 32))
	after := h.HexSum()

	if before == after {
		t.Errorf("updating a slot's hash did not change the conversation hash")
	}
}

func TestConversationHasherOrderIndependenceWithGaps(t *testing.T) {
	updates := []slotHash{
		{0, strings.Repeat("a", 32)},
		{3, strings.Repeat("b", 32)},
		{7, strings.Repeat("c", 32)},
	}
	shuffled := []slotHash{updates[2], updates[0], updates[1]}

	if conversationHash(updates) != conversationHash(shuffled) {
		t.Errorf("update order changed the conversation hash with gaps between slots")
	}
}

func TestConversationHasherSortsSlotsAscending(t *testing.T) {
	h := NewConversationHasher()
	h.UpdateSlot(5, strings.Repeat("a", 32))
	h.UpdateSlot(2, strings.Repeat("b", 32))
	h.UpdateSlot(0, strings.Repeat("c", 32))

	const want = "897714d4491bcc3c081c6481918319aa"
	if got := h.HexSum(); got != want {
		t.Errorf("HexSum() = %q, want %q", got, want)
	}
}

func TestConversationHasherUnstartedSlotsExcluded(t *testing.T) {
	hash := strings.Repeat("a", 32)

	started := conversationHash([]slotHash{{1, hash}})
	emptyUpdate := conversationHash([]slotHash{{0, ""}, {1, hash}})

	if started == emptyUpdate {
		t.Errorf("an explicitly updated slot (even with an empty hash) must contribute to the conversation hash; unstarted streams must not be updated")
	}
}

func TestConversationHasherEmptyInitialHash(t *testing.T) {
	hasher := NewConversationHasher()
	initialHash := hasher.HexSum()

	if initialHash != "" {
		t.Fatalf("initial hash must be an empty string, got %v instead", initialHash)
	}
}
