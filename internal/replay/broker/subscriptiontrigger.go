package broker

import (
	"context"

	"github.com/ivknv/netpb/pkg/database"
	"github.com/ivknv/netpb/pkg/types"
)

// SubscriptionTrigger is used to match chunks based on either the stream hash
// or sender/receiver pair.
type SubscriptionTrigger struct {
	// Slot that the chunk must have
	Slot types.Slot

	// Stream hash that the chunk must match (if empty, will be ignored)
	StreamHash string

	Sender   types.Sender   // Sender that the chunk must match
	Receiver types.Receiver // Receiver that the chunk must match

	// Message number of the chunk within the stream (ignored when StreamHash is specified)
	MsgNumber int64

	// Chunk number within the message (ignored when StreamHash is specified)
	ChunkNumber int64

	// Function that will be used to find the matching chunk
	Query ChunkQueryFunc
}

// Check runs a check on the input chunk. Returns true if subscription can
// trigger, false otherwise.
func (t SubscriptionTrigger) Check(chunk *database.Chunk) bool {
	if t.Slot != chunk.Slot {
		return false
	}

	if len(t.StreamHash) > 0 {
		return t.StreamHash == chunk.HashSoFar
	}

	return t.MsgNumber == chunk.MsgNumber &&
		t.ChunkNumber == chunk.ChunkNumber &&
		t.Sender == chunk.Sender &&
		t.Receiver == chunk.Receiver
}

// ChunkQueryFunc is a function that should check if the chunk matching the
// subscription trigger exists in the database. It must return the sequence
// number of the matching chunk if it exists or 0 otherwise.
//
// previousHash is the conversation hash at the moment of the query.
// minSequenceNumber is the minimum acceptable sequence number of the matching
// chunk.
type ChunkQueryFunc func(
	ctx context.Context,
	previousHash string,
	minSequenceNumber types.SequenceNumber,
	trigger SubscriptionTrigger,
) (types.SequenceNumber, error)
