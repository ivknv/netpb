package broker

import (
	"sync"

	"github.com/ivknv/netpb/pkg/types"
)

// internalSubscription represents a broker subscription to a chunk.
type internalSubscription struct {
	trigger       SubscriptionTrigger
	chunkChannel  chan types.Chunk
	acceptChannel chan struct{}
	cancelChannel chan struct{}
	ackChannel    chan struct{}
	err           error
	once          sync.Once
}

// newInternalSubscription creates a new subscription with a specified trigger.
func newInternalSubscription(trigger SubscriptionTrigger) *internalSubscription {
	return &internalSubscription{
		trigger:       trigger,
		chunkChannel:  make(chan types.Chunk),
		acceptChannel: make(chan struct{}),
		cancelChannel: make(chan struct{}),
		ackChannel:    make(chan struct{}),
	}
}

// Trigger returns the subscription's trigger.
func (s *internalSubscription) Trigger() SubscriptionTrigger {
	return s.trigger
}

// ChunkChannel returns the channel that can be used to send/receive the chunk
// that matches the subscription's trigger.
func (s *internalSubscription) ChunkChannel() chan types.Chunk {
	return s.chunkChannel
}

// AcceptChannel returns the channel that is used to detect when the chunk has
// been accepted by the subscriber.
func (s *internalSubscription) AcceptChannel() <-chan struct{} {
	return s.acceptChannel
}

// Accept closes the accept channel, this notifies the broker that the chunk has
// been accepted.
func (s *internalSubscription) Accept() {
	s.once.Do(func() { close(s.acceptChannel) })
}

// CancelChannel returns the channel that is used to detect when the
// subscription is canceled.
func (s *internalSubscription) CancelChannel() <-chan struct{} {
	return s.cancelChannel
}

// AckChannel returns the channel that is used to detect when the subscription
// has been successfully closed.
func (s *internalSubscription) AckChannel() <-chan struct{} {
	return s.ackChannel
}

// Ack closes the ack channel, this notifies the subscriber that the
// subscription has been successfully closed. This method should not be called
// more than once.
func (s *internalSubscription) Ack() {
	close(s.ackChannel)
}

// Cancel cancels the subscription with specified error. If the subscription
// got canceled for benign reason (e.g. on purpose), err should be
// [ErrSubscriptionCanceled]. This error will be checked by the subscriber
// later.
//
// If the subscription is already canceled or accepted, this method has no
// effect.
func (s *internalSubscription) Cancel(err error) {
	s.once.Do(func() { 
		s.err = err
		close(s.cancelChannel)
	})
}

// Error returns the error stored by the subscription. Must only be called after
// waiting on the cancel channel.
func (s *internalSubscription) Error() error {
	return s.err
}

// IsActive returns true if the subscription is currently active, false otherwise.
func (s *internalSubscription) IsActive() bool {
	select {
	case <-s.AcceptChannel():
	case <-s.CancelChannel():
	default:
		return true
	}

	return false
}
