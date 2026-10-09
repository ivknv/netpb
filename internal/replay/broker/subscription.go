package broker

import (
	"context"
	"time"

	"github.com/ivknv/netpb/pkg/database"
)

// Subscription provides control over an active broker subscription.
// Methods of this interface must not be called concurrently with each other,
// except for [Subscription.Reject], which can be called at any time, even while
// [Subscription.Wait] or [Subscription.Accept] is still running.
type Subscription interface {
	// Wait blocks until either the chunk was received from the broker or the
	// provided context was canceled. If successful, returns the received chunk.
	//
	// This method may run a background goroutine (hedge) to check for chunk's
	// existence to detect when the chunk cannot be delivered. If this
	// background goroutine fails with an error, it will be returned wrapped as
	// [ErrHedgeFailed].
	//
	// hedgeDelay specifies the delay before the hedge is executed. If it's
	// negative, it will not run at all.
	//
	// If the requested chunk cannot be delivered (e.g. it doesn't exist or the
	// conversation ends while waiting), returns [ErrUndeliverable].
	//
	// If the passed context gets canceled, the method exits and returns the
	// context's error. This context error affects only this method call.
	// This method is safe to call multiple times.
	//
	// After [Subscription.Wait] succeeds, the chunk publisher will be blocked
	// until either [Subscription.Accept] or [Subscription.Reject] is called.
	//
	// This method is not safe for concurrent use.
	Wait(ctx context.Context, hedgeDelay time.Duration) (*database.Chunk, error)

	// Accept notifies the broker that the chunk has been accepted by the
	// subscriber and unblocks the flow of chunks. It blocks until the broker
	// fully closes the subscription. If the passed context gets canceled early,
	// the context's error is returned.
	//
	// It's also possible that a competing [Subscription.Reject] call succeeds
	// first, in which case the subscription gets canceled and
	// [ErrSubscriptionCanceled] is returned.
	Accept(ctx context.Context) error

	// Reject cancels the subscription or rejects an already received but not
	// accepted yet chunk. This may cause the broker to look for a different
	// subscription to deliver the chunk to.
	//
	// This method can be safely called after the chunk has been accepted as
	// well, in which case it will have no effect.
	Reject()
}
