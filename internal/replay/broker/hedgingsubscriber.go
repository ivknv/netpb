package broker

import (
	"context"
	"errors"
	"fmt"
	"runtime/debug"
	"sync"
	"time"

	"github.com/ivknv/netpb/pkg/database"
	"github.com/ivknv/netpb/pkg/types"
)

// ErrHedgeNoMatch is returned when the hedging query has determined that the
// chunk does not exist.
var ErrHedgeNoMatch error = errors.New("no matching chunk exists")

var errHedgeCanceled error = errors.New("HedgingSubscriber's hedge has been cancelled")
var errHedgeFailed error = errors.New("HedgingSubscriber's hedge has failed")

// HedgingSubscriber is a wrapper around [Subscriber] that can check the
// possibility of chunk getting delivered concurrently while waiting to receive
// the chunk from the broker.
type HedgingSubscriber struct {
	subscriber Subscriber
	hedge      ChunkQueryFunc
}

// NewHedgingSubscriber creates a new instance of [HedgingSubscriber] that
// wraps the regular subscriber and uses the provided function for checking if
// the chunk exists in [HedgingSubscriber.RecvChunk].
func NewHedgingSubscriber(subscriber Subscriber, hedge ChunkQueryFunc) HedgingSubscriber {
	return HedgingSubscriber{subscriber: subscriber, hedge: hedge}
}

// RecvChunk runs [Subscriber.RecvChunk] with hedging. While waiting for the
// chunk it runs a query to check if the chunk exists in the first place to
// avoid waiting forever. The query runs in a separate goroutine and starts
// only after the specified hedge delay.
//
// Unlike [Subscriber.RecvChunk], it takes [SubscriptionTrigger] as a parameter
// instead of a predicate.
func (s *HedgingSubscriber) RecvChunk(
	ctx context.Context,
	slot types.Slot,
	trigger SubscriptionTrigger,
	hedgeDelay time.Duration,
) (*database.Chunk, error) {
	internalCtx, cancel := context.WithCancelCause(ctx)

	wg := sync.WaitGroup{}
	defer wg.Wait()

	wg.Go(func() {
		defer func() {
			if err := recover(); err != nil {
				cancel(fmt.Errorf("panic: %v\n%s", err, debug.Stack()))
			}
		}()

		timer := time.NewTimer(hedgeDelay)
		defer timer.Stop()

		select {
		case <-internalCtx.Done():
			return
		case <-timer.C:
		}

		exists, err := s.hedge(
			internalCtx,
			s.subscriber,
			slot,
			trigger,
		)

		if err != nil {
			cancel(fmt.Errorf("%w: %w", errHedgeFailed, err))
		} else if !exists {
			cancel(ErrHedgeNoMatch)
		}
	})

	chunk, err := s.subscriber.RecvChunk(internalCtx, slot, trigger.Check)
	cancel(errHedgeCanceled)

	return chunk, err
}

// ChunkQueryFunc is a function that should check if the chunk matching the
// slot number and the subscription trigger exists in the database. It must
// return true if the matching chunk exists or false otherwise.
type ChunkQueryFunc func(
	ctx context.Context,
	subscriber Subscriber,
	slot types.Slot,
	trigger SubscriptionTrigger,
) (bool, error)

// SubscriptionTrigger is a declarative equivalent of [ChunkPredicate].
// It can be used to match chunks based on either the conversation hash or
// sender/receiver pair.
type SubscriptionTrigger struct {
	// Conversation hash that the chunk must match (if empty, will be ignored)
	Hash string

	// Sender that the chunk must match
	Sender types.Sender

	// Receiver that the chunk must match
	Receiver types.Receiver
}

// Check runs a check on the input chunk. Returns true if subscription can
// trigger, false otherwise.
func (t *SubscriptionTrigger) Check(chunk *database.Chunk) bool {
	if len(t.Hash) > 0 {
		return t.Hash == chunk.HashSoFar
	}

	return t.Sender == chunk.Sender && t.Receiver == chunk.Receiver
}
