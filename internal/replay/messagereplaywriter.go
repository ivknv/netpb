package replay

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/ivknv/netpb/internal/common"
	"github.com/ivknv/netpb/internal/replay/broker"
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
//   - context errors - on context cancellation.
//
// Context errors may also be returned at any point.
func (w *MessageReplayWriter) Write(buf []byte) (int, error) {
	w.state.parent.mutex.Lock()
	defer w.state.parent.mutex.Unlock()

	if w.state.endOfMessage {
		return 0, fmt.Errorf(
			"%w: unexpected write past end of message",
			&ChunkMismatchError{
				ReplayID:     w.state.parent.config.ReplayID,
				Slot:         w.state.currentChunk.Slot,
				Sender:       types.Sender(w.state.parent.config.AgentRole),
				Receiver:     types.Receiver(w.state.parent.config.ServerRole),
				PreviousHash: w.state.parent.hash,
				DataInfo:     &MismatchedDataInfo{
					Data:              string(buf),
					EndOfMessage:      true,
					EndOfStream:       w.state.endOfStream,
					EndOfConversation: w.state.endOfConversation,
				},
			},
		)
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
//   - context errors - on context cancellation.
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
	hashableChunk := common.HashableChunk{
		Slot:              w.state.parent.config.Slot,
		Sender:            types.Sender(w.state.parent.config.AgentRole),
		Receiver:          types.Receiver(w.state.parent.config.ServerRole),
		Data:              string(chunkData),
		EndOfMessage:      endOfMessage,
		EndOfStream:       w.state.endOfStream,
		EndOfConversation: w.state.endOfConversation,
	}

	if err := w.getNextChunk(hashableChunk); err != nil {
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

	w.state.parent.deps.AckChunkCallback(chunk.SequenceNumber)
	return nil
}

func (w *MessageReplayWriter) getNextChunk(hashableChunk common.HashableChunk) (error) {
	w.state.parent.deps.StallDeadline.Stall()
	defer w.state.parent.deps.StallDeadline.Unstall()

	hash := common.ComputeChunkHash(w.state.parent.hash, hashableChunk)

	trigger := broker.SubscriptionTrigger{Slot: w.state.parent.config.Slot, Hash: hash}
	subscription := w.state.parent.deps.Subscriber.Subscribe(trigger)

	chunk, err := subscription.Wait(w.ctx, w.queryDelay)
	if err != nil {
		subscription.Reject()

		if e, ok := errors.AsType[*broker.UndeliverableChunkError](err); ok {
			return fmt.Errorf(
				"%w: sent chunk does not exist in the replay",
				&ChunkMismatchError{
					ReplayID:     e.ReplayID,
					Slot:         e.Trigger.Slot,
					Sender:       types.Sender(w.state.parent.config.AgentRole),
					Receiver:     types.Receiver(w.state.parent.config.ServerRole),
					PreviousHash: w.state.parent.hash,
					DataInfo:     &MismatchedDataInfo{
						Data:              hashableChunk.Data,
						Hash:              hash,
						EndOfMessage:      hashableChunk.EndOfMessage,
						EndOfStream:       hashableChunk.EndOfStream,
						EndOfConversation: hashableChunk.EndOfConversation,
					},
				},
			)
		}

		return err
	}

	w.state.subscription = subscription
	w.state.currentChunk = chunk
	w.state.parent.hash = hash

	return nil
}

type messageReplayWriterState struct {
	currentChunk *types.Chunk
	accumulator  *common.ChunkAccumulator
	parent       *StreamReplay
	subscription broker.Subscription

	endOfMessage      bool
	endOfStream       bool
	endOfConversation bool
}
