package broker

import "github.com/ivknv/netpb/pkg/database"

// Subscription provides control over an active broker subscription.
type Subscription interface {
	// Recv blocks until either the chunk was received from the broker or the
	// provided context was canceled. If successful, returns the received chunk.
	// Otherwise, returns the cancellation cause.
	//
	// If the requested chunk cannot be delivered (e.g. it doesn't exist),
	// returns [ErrUndeliverable].
	Recv() (*database.Chunk, error)

	// Accept notifies the broker that the chunk has been accepted by the
	// subscriber and unblocks the flow of chunks.
	Accept()

	// Reject cancels the subscription or rejects an already received but not
	// accepted yet chunk. This will cause the broker to look for a different
	// subscription to deliver the chunk to.
	//
	// This method can be safely called after the chunk has been accepted as well.
	Reject()
}
