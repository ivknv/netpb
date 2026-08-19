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
	helper     *HedgeHelper
}

// NewHedgingSubscriber creates a new instance of [HedgingSubscriber] that
// wraps the regular subscriber and uses the provided function for checking if
// the chunk exists in [HedgingSubscriber.RecvChunk]. The [HedgeHelper] instance
// is used for re-triggering queries when the previous query results expire.
func NewHedgingSubscriber(
	subscriber Subscriber,
	hedge ChunkQueryFunc,
	helper *HedgeHelper,
) HedgingSubscriber {
	return HedgingSubscriber{
		subscriber: subscriber,
		hedge:      hedge,
		helper:     helper,
	}
}

// Close closes the subscriber, does the same as [Subscriber.Close].
func (h *HedgingSubscriber) Close() {
	h.subscriber.Close()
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

		for {
			select {
			case <-internalCtx.Done():
				return
			case <-timer.C:
			}

			oldState := s.subscriber.CurrentHash()
			minSequenceNumber := s.helper.LastSequenceNumber() + 1
			sequenceNumber, err := s.hedge(internalCtx, oldState, minSequenceNumber, slot, trigger)

			if err != nil {
				cancel(fmt.Errorf("%w: %w", errHedgeFailed, err))
				return
			} else if sequenceNumber == 0 {
				cancel(ErrHedgeNoMatch)
				return
			}

			// Re-run the query if the previous result expires
			func() {
				expirationCh := s.helper.Subscribe(sequenceNumber, s.subscriber.ReplayID())
				defer s.helper.Unsubscribe(sequenceNumber, s.subscriber.ReplayID())

				newState := s.subscriber.CurrentHash()
				if oldState == newState {
					select {
					case <-expirationCh:
					case <-internalCtx.Done():
					}
				}
			}()

			timer.Reset(hedgeDelay)
		}
	})

	chunk, err := s.subscriber.RecvChunk(internalCtx, slot, trigger.Check)
	cancel(errHedgeCanceled)

	return chunk, err
}

// ChunkQueryFunc is a function that should check if the chunk matching the
// slot number and the subscription trigger exists in the database. It must
// return the sequence number of the matching chunk if it exists or 0 otherwise.
//
// previousHash is the conversation hash at the moment of the query.
// minSequenceNumber is the minimum acceptable sequence number of the matching
// chunk.
type ChunkQueryFunc func(
	ctx context.Context,
	previousHash string,
	minSequenceNumber types.SequenceNumber,
	slot types.Slot,
	trigger SubscriptionTrigger,
) (types.SequenceNumber, error)

// SubscriptionTrigger is a declarative equivalent of [ChunkPredicate].
// It can be used to match chunks based on either the stream hash or
// sender/receiver pair.
type SubscriptionTrigger struct {
	// Stream hash that the chunk must match (if empty, will be ignored)
	StreamHash string

	Sender   types.Sender   // Sender that the chunk must match
	Receiver types.Receiver // Receiver that the chunk must match

	// Message number of the chunk within the stream (ignored when StreamHash is specified)
	MsgNumber int64

	// Chunk number within the message (ignored when StreamHash is specified)
	ChunkNumber int64
}

// Check runs a check on the input chunk. Returns true if subscription can
// trigger, false otherwise.
func (t SubscriptionTrigger) Check(chunk *database.Chunk) bool {
	if len(t.StreamHash) > 0 {
		return t.StreamHash == chunk.HashSoFar
	}

	return t.MsgNumber == chunk.MsgNumber &&
		t.ChunkNumber == chunk.ChunkNumber &&
		t.Sender == chunk.Sender &&
		t.Receiver == chunk.Receiver
}
