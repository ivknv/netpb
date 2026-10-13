package broker

import (
	"errors"

	"github.com/ivknv/netpb/pkg/types"
)

// ErrInvalidState indicates that the broker is in an invalid state, possibly
// due to invalid or inconsistent chunks.
var ErrInvalidState = errors.New("invalid broker state")

// ErrHedgeFailed indicates that the hedge query has failed with an error.
var ErrHedgeFailed = errors.New("hedge query has failed")

// ErrSubscriptionCanceled indicates that the subscription got canceled while
// waiting for it.
var ErrSubscriptionCanceled = errors.New("subscription got canceled")

// UndeliverableChunkError is returned when it's determined that it's not
// possible for the requested chunk to be delivered by the broker.
type UndeliverableChunkError struct {
	ReplayID          types.ConversationReplayID // Affected replay ID
	Trigger           SubscriptionTrigger        // Subscription's trigger
	CurrentHashes     map[types.Slot]string      // Hash states that were used for the query
	MinSequenceNumber types.SequenceNumber       // Chunk's minimum sequence number constraint
	Chunk *types.Chunk                           // Chunk that the broker failed to send (nil if not applicable)
}

func (e *UndeliverableChunkError) Error() string {
	return "chunk cannot be delivered"
}
