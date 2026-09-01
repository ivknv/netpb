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

// RecvChunk subscribes for receiving a single chunk with matching stream slot
// that matches the provided trigger. This method blocks until either the
// chunk was received from the broker or the provided context was canceled.
// If successful, returns the received chunk. Otherwise, returns the context's
// cancellation cause.
//
// While waiting for the chunk, it runs a query to check if the chunk exists in
// the first place to avoid waiting forever. The query runs in a separate
// goroutine and starts only after the specified hedge delay.
//
// Context cancellation leads to cancellation of the subscription, publisher
// will look for another subscription instead.
func (s Subscriber) RecvChunk(
	ctx context.Context,
	trigger SubscriptionTrigger,
	hedgeDelay time.Duration,
) (*database.Chunk, error) {
	internalCtx, cancel := context.WithCancelCause(ctx)

	if s.broker.queryFunc != nil {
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

	chunk, err := s.broker.recvChunk(internalCtx, s.replayID, trigger)
	cancel(errHedgeCanceled)

	return chunk, err
}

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
