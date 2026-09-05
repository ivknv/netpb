package broker

import (
	"context"
	"errors"
	"fmt"
	"maps"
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

// Subscriber is a broker handle that allows only to receive chunks.
// Each subscriber gets assigned a replay ID and can be used to subscribe to
// multiple slots concurrently.
type Subscriber struct {
	broker   *ChunkBroker
	replayID types.ConversationReplayID
}

// Close deletes the associated subscriptions and any state associated with them.
func (s Subscriber) Close() {
	s.broker.endConversationReplay(s.replayID)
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
	internalCtx, cancel := context.WithCancelCause(ctx)
	wg := sync.WaitGroup{}

	if s.broker.queryFunc != nil {
		wg.Go(func() {
			defer func() {
				if err := recover(); err != nil {
					cancel(fmt.Errorf("panic: %v\n%s", err, debug.Stack()))
				}
			}()

			timer := time.NewTimer(hedgeDelay)
			defer timer.Stop()

			hedgeHelper := s.broker.hedgeHelper

			for {
				select {
				case <-internalCtx.Done():
					return
				case <-timer.C:
				}

				oldState := s.CurrentHashes()
				minSequenceNumber := hedgeHelper.LastSequenceNumber() + 1
				chunk, err := s.broker.queryFunc(internalCtx, oldState, minSequenceNumber, &trigger)

				if err != nil {
					cancel(fmt.Errorf("%w: %w", errHedgeFailed, err))
					return
				} else if chunk == nil {
					cancel(fmt.Errorf("%w (replayID: %v, trigger: %+v, states: %v, minSequenceNumber: %v)", ErrHedgeNoMatch, s.ReplayID(), trigger, oldState, minSequenceNumber))
					return
				}

				// Re-run the query if the previous result expires
				func() {
					expirationCh := hedgeHelper.Subscribe(chunk.SequenceNumber, s.ReplayID())
					defer hedgeHelper.Unsubscribe(chunk.SequenceNumber, s.ReplayID())

					newState := s.CurrentHashes()
					if maps.Equal(oldState, newState) {
						select {
						case <-expirationCh:
						case <-internalCtx.Done():
						}
					}
				}()

				timer.Reset(hedgeDelay)
			}
		})
	}

	internalSubscription := s.broker.subscribe(s.replayID, trigger)
	return &subscriptionImpl{
		onRecv: func() (*database.Chunk, error) {
			defer wg.Wait()
			defer cancel(errHedgeCanceled)

			select {
			case chunk := <-internalSubscription.ChunkChannel():
				return &chunk, nil
			case <-internalCtx.Done():
				s.broker.cancelSubscription(s.replayID, trigger.Slot)
				return nil, context.Cause(internalCtx)
			}
		},
		onAccept: internalSubscription.Accept,
		onReject: func() {
			defer wg.Wait()
			defer cancel(errHedgeCanceled)

			s.broker.cancelSubscription(s.replayID, trigger.Slot)
		},
	}
}

type subscriptionImpl struct {
	onRecv   func() (*database.Chunk, error)
	onAccept func()
	onReject func()
}

func (s *subscriptionImpl) Recv() (*database.Chunk, error) { return s.onRecv() }
func (s *subscriptionImpl) Accept()                        { s.onAccept() }
func (s *subscriptionImpl) Reject()                        { s.onReject() }

// CloseSlot marks the stream slot as closed (i.e. it expects no more chunks
// after hitting end of stream).
func (s Subscriber) CloseSlot(slot types.Slot) {
	s.broker.closeSlot(s.replayID, slot)
}

// CurrentHashes returns a map of the current strem hashes that represents the
// current state of this conversation replay. It should be noted that the hashes
// may get outdated by the time they are used (vulnerable to TOC-TOU bugs), it
// must be used with caution.
func (s Subscriber) CurrentHashes() map[types.Slot]string {
	return s.broker.getCurrentHashes(s.replayID)
}
