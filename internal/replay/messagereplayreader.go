package replay

import (
	"context"
	"errors"
	"fmt"
	"io"
	"time"

	"github.com/ivknv/netpb/internal/common"
	"github.com/ivknv/netpb/internal/replay/broker"
	"github.com/ivknv/netpb/pkg/database"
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
//   - [ErrStall] if the session stalls while waiting for a chunk.
//   - May also return context errors from the session.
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
		return ErrChunkMismatch
	}

	if r.state.subscription != nil {
		return fmt.Errorf("internal error: MessageReplayReader left an unaccepted chunk subscription")
	}

	if r.state.parent.readerState == r.state {
		r.state.parent.readerState = nil
	}

	return nil
}

// Abandon ends the message replay much like [MessageReplayReader.Close] but
// ensures to cancel any active chunk subscriptions. This method should be used
// instead of [MessageReplayReader.Close] when the intention is to cleanup
// after an error without failing the replay session.
func (r *MessageReplayReader) Abandon() {
	r.state.parent.mutex.Lock()
	defer r.state.parent.mutex.Unlock()

	if r.state.subscription != nil {
		r.state.subscription.Reject()
		r.state.subscription = nil
	}

	if r.state.parent.readerState == r.state {
		r.state.parent.readerState = nil
	}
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

	r.state.parent.hasher.Write(common.MakeHashableChunk(*chunk))
	r.state.currentChunk = nil

	if err := r.state.parent.deps.AckChunkCallback(chunk.SequenceNumber); err != nil {
		return err
	}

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

	subscription := r.state.parent.deps.Subscriber.Subscribe(r.ctx, trigger, r.queryDelay)

	chunk, err := subscription.Recv(r.ctx)
	if errors.Is(err, broker.ErrUndeliverable) {
		return fmt.Errorf("%w: %w", ErrChunkMismatch, err)
	} else if err != nil {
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
	currentChunk *database.Chunk

	endOfMessage      bool
	endOfStream       bool
	endOfConversation bool
	subscription      broker.Subscription

	parent *StreamReplay
}
