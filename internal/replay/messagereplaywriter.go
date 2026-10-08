package replay

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/ivknv/netpb/internal/common"
	"github.com/ivknv/netpb/internal/replay/broker"
	"github.com/ivknv/netpb/pkg/database"
	"github.com/ivknv/netpb/pkg/types"
)

// MessageReplayWriter implements [io.WriteCloser] and allows writing into the
// outgoing message replay. It's linked to a parent [StreamReplay] until closed.
type MessageReplayWriter struct {
	ctx        context.Context
	queryDelay time.Duration
	state      *messageReplayWriterState
}

// Write buffers and checks the outgoing message data contained in buf.
//
// Possible error codes:
//   - [ErrChunkMismatch] - buffered data does not match the recorded chunk.
//   - [ErrStall] - the session stalled while advancing to the next chunk.
//
// Context errors may also be returned at any point.
func (w *MessageReplayWriter) Write(buf []byte) (int, error) {
	w.state.parent.mutex.Lock()
	defer w.state.parent.mutex.Unlock()

	if w.state.endOfMessage {
		return 0, ErrChunkMismatch
	}

	return w.state.accumulator.Write(buf, w.onChunkAccumulated)
}

// Close signals the end of message. It flushes any remaining buffered data,
// verifies it against the recorded message and unlinks the writer from its
// parent [StreamReplay] instance.
//
// Must be called after the last [MessageReplayWriter.Write].
//
// Returns:
//   - [ErrChunkMismatch] - buffered data does not match the recorded message.
//   - [ErrStall] - the session stalled while advancing chunks.
//
// Database and context errors may also be returned.
func (w *MessageReplayWriter) Close() error {
	w.state.parent.mutex.Lock()
	defer w.state.parent.mutex.Unlock()

	if w.state.endOfMessage {
		return nil
	}

	return w.state.accumulator.Finalize(w.onChunkAccumulated)
}

func (w *MessageReplayWriter) onChunkAccumulated(chunkData []byte, endOfMessage bool) error {
	w.state.parent.hasher.Write(common.HashableChunk{
		Slot:              w.state.parent.config.Slot,
		Sender:            types.Sender(w.state.parent.config.AgentRole),
		Receiver:          types.Receiver(w.state.parent.config.ServerRole),
		Data:              string(chunkData),
		EndOfMessage:      endOfMessage,
		EndOfStream:       w.state.endOfStream,
		EndOfConversation: w.state.endOfConversation,
	})

	currentHash := w.state.parent.hasher.HexSum()
	if err := w.getNextChunk(currentHash); err != nil {
		return err
	}

	if err := w.ackChunk(); err != nil {
		return err
	}

	if endOfMessage {
		w.state.endOfMessage = true

		if w.state.endOfConversation {
			w.state.parent.deps.OnConversationEnd()
		}

		if w.state.parent.writerState == w.state {
			w.state.parent.writerState = nil
		}
	}

	return nil
}

func (w *MessageReplayWriter) ackChunk() error {
	chunk := w.state.currentChunk
	if chunk == nil {
		return nil
	}

	w.state.currentChunk = nil

	if w.state.subscription != nil {
		if err := w.state.subscription.Accept(w.ctx); err != nil {
			return err
		}

		w.state.subscription = nil
	}

	return w.state.parent.deps.AckChunkCallback(chunk.SequenceNumber)
}

func (w *MessageReplayWriter) getNextChunk(streamHash string) error {
	w.state.parent.deps.StallDeadline.Stall()
	defer w.state.parent.deps.StallDeadline.Unstall()

	trigger := broker.SubscriptionTrigger{Slot: w.state.parent.config.Slot, StreamHash: streamHash}
	subscription := w.state.parent.deps.Subscriber.Subscribe(w.ctx, trigger, w.queryDelay)

	chunk, err := subscription.Recv(w.ctx)
	if errors.Is(err, broker.ErrUndeliverable) {
		return fmt.Errorf("%w: %w", ErrChunkMismatch, err)
	} else if err != nil {
		return err
	}

	w.state.subscription = subscription
	w.state.currentChunk = chunk

	return nil
}

type messageReplayWriterState struct {
	currentChunk *database.Chunk
	accumulator  *common.ChunkAccumulator
	parent       *StreamReplay
	subscription broker.Subscription

	endOfMessage      bool
	endOfStream       bool
	endOfConversation bool
}
