package kvstore

import (
	rand "math/rand/v2"
	"sync"
	"time"
)

// KVStoreService is a basic key-value store interface. It's defined as an
// interface to let us substitute the implementation with a record/replay proxy.
//
// It's designed purely to demonstrate netpb's concurrent record and replay
// features. Imagine it's Redis or some other external REST API or something.
type KVStoreService interface {
	SetValue(key, value string) error
	GetValue(key string) (string, error)
	DeleteValue(key string) error
}

// kvStoreServiceImpl is just a [sync.Map] with added randomized delay that is
// meant to model API and network delay.
//
// The artificial delays are long on purpose, this makes it easier to
// demonstrate the benefit of replay - it can bypass external server response
// and networking delays.
type kvStoreServiceImpl struct {
	kvstore  sync.Map
	maxDelay time.Duration
}

func NewKVStoreService(maxDelay time.Duration) KVStoreService {
	return &kvStoreServiceImpl{maxDelay: maxDelay}
}

func (s *kvStoreServiceImpl) SetValue(key, value string) error {
	s.delay()
	s.kvstore.Store(key, value)
	return nil
}

func (s *kvStoreServiceImpl) GetValue(key string) (string, error) {
	s.delay()
	v, ok := s.kvstore.Load(key)
	if !ok {
		return "", nil
	}

	return v.(string), nil
}

func (s *kvStoreServiceImpl) DeleteValue(key string) error {
	s.delay()
	s.kvstore.Delete(key)
	return nil
}

func (s *kvStoreServiceImpl) delay() {
	if s.maxDelay > 0 {
		time.Sleep(time.Duration(rand.IntN(int(s.maxDelay))))
	}
}
