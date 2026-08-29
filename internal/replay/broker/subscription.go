package broker

import (
	"sync"

	"github.com/ivknv/netpb/pkg/database"
)

type Subscription struct {
	trigger       SubscriptionTrigger
	chunkChannel  chan database.Chunk
	cancelChannel chan struct{}
	once          sync.Once
}

func NewSubscription(trigger SubscriptionTrigger) *Subscription {
	return &Subscription{
		trigger: trigger,
		chunkChannel: make(chan database.Chunk),
		cancelChannel: make(chan struct{}),
	}
}

func (s *Subscription) Trigger() SubscriptionTrigger {
	return s.trigger
}

func (s *Subscription) ChunkChannel() chan database.Chunk {
	return s.chunkChannel
}

func (s *Subscription) CancelChannel() <-chan struct{} {
	return s.cancelChannel
}

func (s *Subscription) Close() {
	s.once.Do(func() { close(s.cancelChannel) })
}
