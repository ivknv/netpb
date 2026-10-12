package internal

import "github.com/ivknv/netpb/pkg/types"

// SubscriptionTrigger is used to match chunks based on either the stream hash
// or sender/receiver pair.
type SubscriptionTrigger struct {
	// Slot that the chunk must have
	Slot types.Slot

	// Stream hash that the chunk must match (if empty, will be ignored)
	Hash string

	// Sender that the chunk must match. Checked only if Hash is empty.
	Sender types.Sender

	// Receiver that the chunk must match. Checked only if Hash is empty.
	Receiver types.Receiver
}

// Check runs a check on the input chunk. Returns true if subscription can
// trigger, false otherwise.
func (t SubscriptionTrigger) Check(chunk *types.Chunk) bool {
	if t.Slot != chunk.Slot {
		return false
	}

	if len(t.Hash) > 0 {
		return t.Hash == chunk.Hash
	}

	return t.Sender == chunk.Sender && t.Receiver == chunk.Receiver
}
