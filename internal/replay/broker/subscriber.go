package broker

import (
	"context"
	"errors"
	"fmt"
	"runtime/debug"
	"sync"
	"time"

	"github.com/ivknv/netpb/internal/replay/broker/internal"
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

// Subscribe subscribes for receiving a single chunk that matches the provided
// trigger. Returns a [Subscription] instance that can be used to wait for and
// receive the chunk or cancel the subscription.
//
// Subscription can be canceled by calling [Subscription.Reject].
func (s Subscriber) Subscribe(trigger SubscriptionTrigger) Subscription {
	return &subscriptionImpl{
		trigger:              trigger,
		replayID:             s.ReplayID(),
		broker:               s.broker,
		internalSubscription: s.broker.subscribe(s.replayID, trigger),
	}
}

// Abandon cancels all the associated subscriptions and deletes all broker state
// associated with the subscriber. This method is useful for speculative probes
// that may otherwise leave lingering state that will never be used by the
// broker. The subscriber handle must not be used after it's abandoned.
//
// Normally, all the associated state is automatically cleaned up when a chunk
// with EndOfConversation=true is accepted by one of the subscriptions.
//
// This method should only be called if the subscriber handle is verifiably
// unreachable by the broker.
//
// Misuse of this method may cause panics.
func (s Subscriber) Abandon() {
	s.broker.abandonReplayID(s.replayID)
}

// CurrentHashes returns a map of the current stream hashes that represents the
// current state of this conversation replay. It should be noted that the hashes
// may get outdated by the time they are used (vulnerable to TOC-TOU bugs), it
// must be used with caution.
func (s Subscriber) CurrentHashes() map[types.Slot]string {
	return s.broker.getCurrentHashes(s.replayID)
}

type subscriptionImpl struct {
	trigger              SubscriptionTrigger
	replayID             types.ConversationReplayID
	broker               *ChunkBroker
	internalSubscription *internal.InternalSubscription

	result     *types.Chunk
	hedgeError error
}

func (s *subscriptionImpl) Wait(ctx context.Context, hedgeDelay time.Duration) (*types.Chunk, error) {
	if s.result != nil {
		return s.result, nil
	}

	wg := sync.WaitGroup{}
	defer wg.Wait()

	internalCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	currentHash := s.broker.getCurrentHash(s.replayID, s.trigger.Slot)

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
	needQuery := hedgeDelay >= 0 &&
		s.broker.queryFunc != nil &&
		(currentHash == "" || s.trigger.Hash != "")
	s.hedgeError = nil

	if needQuery {
		wg.Go(func() { s.hedgeQuery(internalCtx, cancel, currentHash, hedgeDelay) })
	}

	select {
	case chunk := <-s.internalSubscription.ChunkChannel():
		s.result = &chunk
		return &chunk, nil
	case <-s.internalSubscription.CancelChannel():
		return nil, ErrSubscriptionCanceled
	case <-internalCtx.Done():
		wg.Wait()
		if s.hedgeError != nil && ctx.Err() == nil {
			return nil, s.hedgeError
		}

		return nil, internalCtx.Err()
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func (s *subscriptionImpl) hedgeQuery(
	internalCtx context.Context,
	cancel context.CancelFunc,
	currentHash string,
	hedgeDelay time.Duration,
) {
	defer func() {
		if err := recover(); err != nil {
			if s.hedgeError == nil {
				s.hedgeError = fmt.Errorf("panic: %v\n%s", err, debug.Stack())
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
	state := map[types.Slot]string{s.trigger.Slot: currentHash}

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
		candidateChunk, err := s.broker.queryFunc(internalCtx, state, minSequenceNumber, s.trigger)

		if err != nil {
			s.hedgeError = fmt.Errorf("%w: %w", ErrHedgeFailed, err)
			cancel()
			return
		} else if candidateChunk == nil {
			err := fmt.Errorf(
				"%w (replayID: %v, trigger: %+v, state: %v, minSequenceNumber: %v)",
				&UndeliverableChunkError{
					ReplayID:          s.replayID,
					Trigger:           s.trigger,
					CurrentHashes:     state,
					MinSequenceNumber: minSequenceNumber,
				},
				s.replayID,
				s.trigger,
				state,
				minSequenceNumber,
			)
			s.hedgeError = err
			cancel()
			return
		}

		// Re-run the query if the previous result expires.
		// It expires if the candidate chunk gets delivered.
		ok := func() bool {
			expirationCh := hedgeHelper.Subscribe(candidateChunk.SequenceNumber, s.replayID)
			defer hedgeHelper.Unsubscribe(candidateChunk.SequenceNumber, s.replayID)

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
}

func (s *subscriptionImpl) Accept(ctx context.Context) error {
	if s.result == nil {
		panic(errors.New("Attempt to call Subscription.Accept() before it succeeded"))
	}

	s.internalSubscription.Accept()

	// Wait for the subscription to be fully closed by the broker. If
	// we don't wait, there could be a race condition between the chunk
	// broker's internal state and subscriber's background query
	// goroutine (it may get a stale version of current hashes, leading
	// to an invalid query)
	select {
	case <-s.internalSubscription.AckChannel():
		return nil
	case <-s.internalSubscription.CancelChannel():
		return ErrSubscriptionCanceled
	case <-ctx.Done():
		// Handle possible race condition: context.Done() case might fire even
		// if AckChannel()/CancelChannel() was first. In that case, returning
		// context error would be incorrect - operation has completed (or
		// subscription got explicitly canceled) and context cancellation had
		// no effect on it.
		select {
		case <-s.internalSubscription.AckChannel():
			return nil
		case <-s.internalSubscription.CancelChannel():
			return ErrSubscriptionCanceled
		default:
		}

		return ctx.Err()
	}
}

func (s *subscriptionImpl) Reject() {
	s.broker.cancelSubscription(s.replayID, s.trigger.Slot, s.internalSubscription)
}
