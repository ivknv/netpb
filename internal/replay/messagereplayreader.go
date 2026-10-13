package replay

import (
	"context"
	"errors"
	"fmt"
	"io"
	"time"

	"github.com/ivknv/netpb/internal/replay/broker"
	"github.com/ivknv/netpb/pkg/types"
)

// MessageReplayReader implements [io.ReadCloser] and allows reading the
// message replay. It's linked to a parent [StreamReplay] until closed.
type MessageReplayReader struct {
	ctx        context.Context
	queryDelay time.Duration
	state      *messageReplayReaderState
}

// Reads replayed response data into buf. It behaves like [io.Reader]: it
// returns the number of bytes read, and [io.EOF] when all recorded data from
// the server role has been exhausted.
//
// Read blocks if the internal buffer is empty but more chunks are expected
// - it waits for the next chunk from the broker, subject to the session's
// stall timeout.
//
// Possible errors:
//   - [ErrChunkMismatch] on unexpected stream direction;
//   - context errors on context cancellation.
func (r *MessageReplayReader) Read(buf []byte) (int, error) {
	if len(buf) == 0 {
		return 0, nil
	}

	r.state.parent.mutex.Lock()
	defer r.state.parent.mutex.Unlock()

	for {
		if r.state.endOfMessage {
			return 0, io.EOF
		}

		var n int
		if r.state.currentChunk != nil {
			n = copy(buf, r.state.currentChunk.Data[r.state.bufPosition:])
			r.state.bufPosition += n
			r.state.parent.readerMsgPosition.Add(int64(n))
		}

		if n > 0 {
			if r.state.currentChunk.EndOfMessage && r.state.bufPosition >= len(r.state.currentChunk.Data) {
				r.state.endOfMessage = true
				r.state.parent.readerEndOfMessage.Store(true)

				if err := r.ackChunk(); err != nil {
					return n, err
				}

				if r.state.endOfConversation {
					r.state.parent.deps.OnConversationEnd()
				}
			}

			return n, nil
		}

		if err := r.ackChunk(); err != nil {
			return n, err
		}

		if err := r.getNextChunk(); err != nil {
			return n, err
		}
	}
}

// Close ends the message replay and unlinks the reader from its parent
// [StreamReplay] instance.
//
// Possible error codes:
//   - [ErrChunkMismatch] - if the message was not fully consumed, the reader
//     will not be closed.
func (r *MessageReplayReader) Close() error {
	r.state.parent.mutex.Lock()
	defer r.state.parent.mutex.Unlock()

	if !r.state.endOfMessage {
		chunk := r.state.currentChunk
		if chunk != nil {
			chunk = new(*chunk)
		}

		return fmt.Errorf(
			"%w: attempt to close undrained reader",
			&ChunkMismatchError{
				ReplayID:     r.state.parent.config.ReplayID,
				Slot:         r.state.currentChunk.Slot,
				Sender:       types.Sender(r.state.parent.config.ServerRole),
				Receiver:     types.Receiver(r.state.parent.config.AgentRole),
				PreviousHash: r.state.parent.hash,
			},
		)
	}

	if r.state.subscription != nil {
		return fmt.Errorf("internal error: MessageReplayReader left an unaccepted chunk subscription")
	}

	if r.state.parent.readerState == r.state {
		r.state.parent.readerState = nil
	}

	return nil
}

// EndOfMessage returns true if the reader has hit the end of message, false
// otherwise. This flag is not set until the first chunk in the message is
// received from the broker.
func (r *MessageReplayReader) EndOfMessage() bool {
	r.state.parent.mutex.Lock()
	defer r.state.parent.mutex.Unlock()

	return r.state.endOfMessage
}

// EndOfStream returns true if the message marks the end of stream, false
// otherwise. This flag is not set until the first chunk in the message is
// received from the broker.
func (r *MessageReplayReader) EndOfStream() bool {
	r.state.parent.mutex.Lock()
	defer r.state.parent.mutex.Unlock()

	return r.state.endOfStream
}

// EndOfConversation returns true if the message marks the end of conversation,
// false otherwise. This flag is not set until the first chunk in the message
// is received from the broker.
func (r *MessageReplayReader) EndOfConversation() bool {
	r.state.parent.mutex.Lock()
	defer r.state.parent.mutex.Unlock()

	return r.state.endOfConversation
}

func (r *MessageReplayReader) ackChunk() error {
	chunk := r.state.currentChunk
	if chunk == nil {
		return nil
	}

	r.state.parent.hash = chunk.Hash
	r.state.currentChunk = nil

	r.state.parent.deps.AckChunkCallback(chunk.SequenceNumber)

	if r.state.subscription != nil {
		if err := r.state.subscription.Accept(r.ctx); err != nil {
			return err
		}

		r.state.subscription = nil
	}

	return nil
}

func (r *MessageReplayReader) getNextChunk() error {
	r.state.parent.deps.StallDeadline.Stall()
	defer r.state.parent.deps.StallDeadline.Unstall()

	trigger := broker.SubscriptionTrigger{
		Slot:     r.state.parent.config.Slot,
		Sender:   types.Sender(r.state.parent.config.ServerRole),
		Receiver: types.Receiver(r.state.parent.config.AgentRole),
	}

	subscription := r.state.parent.deps.Subscriber.Subscribe(trigger)
	chunk, err := subscription.Wait(r.ctx, r.queryDelay)
	if err != nil {
		subscription.Reject()
		if e, ok := errors.AsType[*broker.UndeliverableChunkError](err); ok {
			return fmt.Errorf(
				"%w: %v",
				&ChunkMismatchError{
					ReplayID:     e.ReplayID,
					Slot:         e.Trigger.Slot,
					Sender:       types.Sender(r.state.parent.config.ServerRole),
					Receiver:     types.Receiver(r.state.parent.config.AgentRole),
					PreviousHash: r.state.parent.hash,
				},
				err,
			)
		}

		return err
	}

	r.state.subscription = subscription

	r.state.bufPosition = 0
	r.state.currentChunk = chunk

	r.state.endOfStream = chunk.EndOfStream
	r.state.endOfConversation = chunk.EndOfConversation

	if chunk.EndOfMessage && len(chunk.Data) == 0 {
		r.state.endOfMessage = true
		r.state.parent.readerEndOfMessage.Store(true)

		if err := r.ackChunk(); err != nil {
			return err
		}

		if chunk.EndOfConversation {
			r.state.parent.deps.OnConversationEnd()
		}
	}

	return nil
}

type messageReplayReaderState struct {
	bufPosition  int
	currentChunk *types.Chunk

	endOfMessage      bool
	endOfStream       bool
	endOfConversation bool
	subscription      broker.Subscription

	parent *StreamReplay
}
