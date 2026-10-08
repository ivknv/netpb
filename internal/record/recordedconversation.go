package record

import (
	"fmt"
	"sync"

	"github.com/ivknv/netpb/internal/common"
	"github.com/ivknv/netpb/pkg/types"
)

type RecordedConversation struct {
	id        types.ConversationID
	chunkSize int

	session *RecordSession

	mutex     sync.Mutex
	slots     map[types.Slot]*RecordedStream
	finalized bool
}

func (c *RecordedConversation) ID() types.ConversationID {
	return c.id
}

// Close closes all the streams
func (c *RecordedConversation) Close() error {
	c.mutex.Lock()
	defer c.mutex.Unlock()

	var firstErr error
	for _, stream := range c.slots {
		if err := stream.Close(); err != nil && firstErr == nil {
			firstErr = err
		}
	}

	return firstErr
}

// StartNewStream starts recording a new stream under the specified slot
// number.

// If there's already a stream associated with this slot, returns [ErrConflict].
// If the conversation has already been finalized, returns [ErrConversationFinalized].
// Otherwise, returns the new [RecordedStream] instance.
func (c *RecordedConversation) StartNewStream(slot types.Slot) (*RecordedStream, error) {
	stream := RecordedStream{
		slot:         slot,
		chunkSize:    c.chunkSize,
		session:      c.session,
		conversation: c,
		hasher:       common.NewChunkHasher(),
	}

	c.mutex.Lock()
	defer c.mutex.Unlock()

	if c.finalized {
		return nil, fmt.Errorf("cannot start new stream: %w", ErrConversationFinalized)
	}

	if _, ok := c.slots[slot]; ok {
		return nil, ErrConflict
	}

	c.slots[slot] = &stream

	return &stream, nil
}

// GetStream returns the stream associated with the specified slot. If there's
// no stream, returns nil.
func (c *RecordedConversation) GetStream(slot types.Slot) *RecordedStream {
	c.mutex.Lock()
	defer c.mutex.Unlock()

	return c.slots[slot]
}

// Finalize finalizes and closes the conversation. If there are unfinished
// streams, fails with [ErrUnfinishedStreams].
func (c *RecordedConversation) Finalize() error {
	err := func() error {
		c.mutex.Lock()
		defer c.mutex.Unlock()

		for _, stream := range c.slots {
			if !stream.IsFinalized() {
				return fmt.Errorf("cannot finalize conversation: %w", ErrUnfinishedStreams)
			}
		}

		c.finalized = true
		return nil
	}()
	if err != nil {
		return err
	}

	c.session.deleteConversation(c.id)
	return nil
}

// Discard finalizes and discards the conversation if it's empty (nothing was
// recorded). If this precondition is not met, fails with [ErrConversationNotEmpty].
func (c *RecordedConversation) Discard() error {
	err := func() error {
		c.mutex.Lock()
		defer c.mutex.Unlock()

		if len(c.slots) != 0 {
			return fmt.Errorf("cannot discard conversation: %w", ErrConversationNotEmpty)
		}

		c.finalized = true
		return nil
	}()
	if err != nil {
		return err
	}

	c.session.deleteConversation(c.id)
	return nil
}
