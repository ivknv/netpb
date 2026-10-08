package broker

import (
	"context"
	"fmt"
	"runtime/debug"
	"sync"
	"time"

	"github.com/ivknv/netpb/pkg/database"
	"github.com/ivknv/netpb/pkg/types"
)

// Subscriber is a broker handle that allows only to receive chunks.
// Each subscriber gets assigned a replay ID and can be used to subscribe to
// multiple slots concurrently.
type Subscriber struct {
	broker   *ChunkBroker
	replayID types.ConversationReplayID
}

// ReplayID returns the replay ID associated with the subscriber.
func (s Subscriber) ReplayID() types.ConversationReplayID {
	return s.replayID
}

// RecvChunk subscribes for receiving a single chunk that matches the provided
// trigger. Returns a [Subscription] instance that can be used to wait for and
// receive the chunk or cancel the subscription.
//
// It runs a query in a background goroutine to check if the chunk exists in
// the first place to avoid waiting forever. The query runs only after the
// specified hedge delay.
//
// Context cancellation leads to cancellation of the query but might not
// immediately affect the subscription. The subscription will remain active
// until [Subscription.Recv] or [Subscription.Reject] are called.
func (s Subscriber) Subscribe(
	ctx context.Context,
	trigger SubscriptionTrigger,
	hedgeDelay time.Duration,
) Subscription {
	internalCtx, cancel := context.WithCancel(ctx)
	wg := sync.WaitGroup{}

	currentHash := s.broker.getCurrentHash(s.replayID, trigger.Slot)

	// In practice, only need to check for chunk's existence in two cases:
	// 1) This is the first chunk in the stream.
	// 2) Trigger is hash-based - chunk with this content might not exist, we
	//  may be able detect that early. False positives are still possible
	//  in rare cases, but even in that case, the mismatch will still
	//  materialize as an error when it actually happens, this will not result
	//  in an indefinite hang.
	//
	// In other cases we know for sure that some matching chunk definitely
	// exists at some point.
	needQuery := s.broker.queryFunc != nil && (currentHash == "" || trigger.StreamHash != "")
	var hedgeError error

	if needQuery {
		wg.Go(func() {
			defer func() {
				if err := recover(); err != nil {
					if hedgeError == nil {
						hedgeError = fmt.Errorf("panic: %v\n%s", err, debug.Stack())
					}
					cancel()
				}
			}()

			timer := time.NewTimer(hedgeDelay)
			defer timer.Stop()

			hedgeHelper := s.broker.hedgeHelper

			// We ignore current hash states of the other slots to avoid false
			// negatives that can occur due to conversation switching. False
			// positives are tolerable, but false negatives are not.
			state := map[types.Slot]string{trigger.Slot: currentHash}

			for {
				select {
				case <-internalCtx.Done():
					return
				case <-timer.C:
				}

				// We limit the pool of plausible candidate chunks based on the
				// minimum sequence number - if the chunk's sequence number is
				// less that the last delivered one (which grows monotonically),
				// it won't be delivered again (unless it's a repeat due to
				// conversation switching, but there must be an equivalent chunk
				// ahead anyway for that, so this works out).
				minSequenceNumber := hedgeHelper.LastSequenceNumber() + 1
				candidateChunk, err := s.broker.queryFunc(internalCtx, state, minSequenceNumber, trigger)

				if err != nil {
					hedgeError = fmt.Errorf("%w: %w", ErrHedgeFailed, err)
					cancel()
					return
				} else if candidateChunk == nil {
					err := fmt.Errorf(
						"%w (replayID: %v, trigger: %+v, state: %v, minSequenceNumber: %v)",
						ErrUndeliverable,
						s.ReplayID(),
						trigger,
						state,
						minSequenceNumber,
					)
					hedgeError = err
					cancel()
					return
				}

				// Re-run the query if the previous result expires.
				// It expires if the candidate chunk gets delivered.
				ok := func() bool {
					expirationCh := hedgeHelper.Subscribe(candidateChunk.SequenceNumber, s.ReplayID())
					defer hedgeHelper.Unsubscribe(candidateChunk.SequenceNumber, s.ReplayID())

					select {
					case <-expirationCh:
						return true
					case <-internalCtx.Done():
						return false
					}
				}()
				if !ok {
					return
				}

				// Delay repeat queries to avoid bombarding the database
				timer.Reset(hedgeDelay)
			}
		})
	}

	internalSubscription := s.broker.subscribe(s.replayID, trigger)
	return &subscriptionImpl{
		onRecv: func(ctx context.Context) (*database.Chunk, error) {
			select {
			case chunk := <-internalSubscription.ChunkChannel():
				cancel()
				defer wg.Wait()

				return &chunk, nil
			case <-internalSubscription.CancelChannel():
				cancel()
				defer wg.Wait()

				return nil, fmt.Errorf("%w: subscription was canceled", ErrUndeliverable)
			case <-internalCtx.Done():
				s.broker.cancelSubscription(s.replayID, trigger.Slot, internalSubscription)

				wg.Wait()
				if hedgeError != nil {
					return nil, hedgeError
				}

				return nil, internalCtx.Err()
			case <-ctx.Done():
				defer wg.Wait()
				s.broker.cancelSubscription(s.replayID, trigger.Slot, internalSubscription)
				return nil, ctx.Err()
			}
		},
		onAccept: func(ctx context.Context) error {
			internalSubscription.Accept()

			// Wait for the subscription to be fully closed by the broker. If
			// we don't wait, there could be a race condition between the chunk
			// broker's internal state and subscriber's background query
			// goroutine (it may get a stale version of current hashes, leading
			// to an invalid query)
			select {
			case <-internalSubscription.AckChannel():
				return nil
			case <-ctx.Done():
				return ctx.Err()
			}
		},
		onReject: func() {
			cancel()

			defer wg.Wait()

			s.broker.cancelSubscription(s.replayID, trigger.Slot, internalSubscription)
		},
	}
}

type subscriptionImpl struct {
	onRecv   func(ctx context.Context) (*database.Chunk, error)
	onAccept func(ctx context.Context) error
	onReject func()
}

func (s *subscriptionImpl) Recv(ctx context.Context) (*database.Chunk, error) {
	return s.onRecv(ctx)
}

func (s *subscriptionImpl) Accept(ctx context.Context) error { return s.onAccept(ctx) }
func (s *subscriptionImpl) Reject()                          { s.onReject() }

// CurrentHashes returns a map of the current strem hashes that represents the
// current state of this conversation replay. It should be noted that the hashes
// may get outdated by the time they are used (vulnerable to TOC-TOU bugs), it
// must be used with caution.
func (s Subscriber) CurrentHashes() map[types.Slot]string {
	return s.broker.getCurrentHashes(s.replayID)
}
