package internal

import (
	"sync"

	"github.com/ivknv/netpb/pkg/database"
)

// InternalSubscription represents a broker subscription to a chunk.
type InternalSubscription struct {
	trigger       SubscriptionTrigger
	chunkChannel  chan database.Chunk
	acceptChannel chan struct{}
	cancelChannel chan struct{}
	ackChannel    chan struct{}
	once          sync.Once
}

// NewInternalSubscription creates a new subscription with a specified trigger.
func NewInternalSubscription(trigger SubscriptionTrigger) *InternalSubscription {
	return &InternalSubscription{
		trigger:       trigger,
		chunkChannel:  make(chan database.Chunk),
		acceptChannel: make(chan struct{}),
		cancelChannel: make(chan struct{}),
		ackChannel:    make(chan struct{}),
	}
}

// Trigger returns the subscription's trigger.
func (s *InternalSubscription) Trigger() SubscriptionTrigger {
	return s.trigger
}

// ChunkChannel returns the channel that can be used to send/receive the chunk
// that matches the subscription's trigger.
func (s *InternalSubscription) ChunkChannel() chan database.Chunk {
	return s.chunkChannel
}

// AcceptChannel returns the channel that is used to detect when the chunk has
// been accepted by the subscriber.
func (s *InternalSubscription) AcceptChannel() <-chan struct{} {
	return s.acceptChannel
}

// Accept closes the accept channel, this notifies the broker that the chunk has
// been accepted.
func (s *InternalSubscription) Accept() {
	s.once.Do(func() { close(s.acceptChannel) })
}

// CancelChannel returns the channel that is used to detect when the
// subscription is canceled.
func (s *InternalSubscription) CancelChannel() <-chan struct{} {
	return s.cancelChannel
}

// AckChannel returns the channel that is used to detect when the subscription
// has been successfully closed.
func (s *InternalSubscription) AckChannel() <-chan struct{} {
	return s.ackChannel
}

// Ack closes the ack channel, this notifies the subscriber that the
// subscription has been successfully closed. This method should not be called
// more than once.
func (s *InternalSubscription) Ack() {
	close(s.ackChannel)
}

// Cancel cancels the subscription.
func (s *InternalSubscription) Cancel() {
	s.once.Do(func() { close(s.cancelChannel) })
}

// IsActive returns true if the subscription is currently active, false otherwise.
func (s *InternalSubscription) IsActive() bool {
	select {
	case <-s.AcceptChannel():
	case <-s.CancelChannel():
	default:
		return true
	}

	return false
}
