package loopback

import (
	"context"
	"fmt"
	"runtime/debug"
	"sync"

	"github.com/ivknv/netpb/pkg/client"
	"github.com/ivknv/netpb/pkg/database"
	"github.com/ivknv/netpb/pkg/types"
)

// A netpb record agent implementation that simply records input chunks. This
// is only useful for testing purposes since it essentially just creates a copy
// of another existing database.
type LoopbackRecordAgent struct {
	sessionID  types.RecordSessionID
	sessionCtx context.Context
	cancel     context.CancelCauseFunc

	mutex sync.Mutex
	wg    sync.WaitGroup

	recordClient  *client.RecordClient
	streams       map[types.StreamID]*streamRecordingHandle
	conversations map[types.ConversationID]*conversationRecordingHandle
}

// Creates a new [LoopbackRecordAgent] instance that will use the provided
// record client and session ID to interact with the server.
func NewLoopbackRecordAgent(recordClient *client.RecordClient, sessionID types.RecordSessionID) *LoopbackRecordAgent {
	sessionCtx, cancel := context.WithCancelCause(context.Background())

	return &LoopbackRecordAgent{
		sessionID:     sessionID,
		sessionCtx:    sessionCtx,
		cancel:        cancel,
		recordClient:  recordClient,
		streams:       make(map[types.StreamID]*streamRecordingHandle),
		conversations: make(map[types.ConversationID]*conversationRecordingHandle),
	}
}

// Steps one chunk through the session. ctx can be used to canceling the step.
//
// Note: canceling ctx will also cancel whole session's context, which may
// break the session if it's continued afterwards.
//
// Some of the chunk fields are unused (such as the hash) and cannot be fully
// validated. It is presumed that input data is valid and consistent.
//
// If successful, returns nothing. If an error is returned, the session must be
// canceled and closed.
//
// Possible error codes:
//   - [base.ErrSessionNotFound] when the record session is not active.
//   - [ErrChunkInconsistency] when an inconsistency is detected in the input
//     chunk (e.g. unexpected value of [database.Chunk.MessageNumber]),
//     this means the chunk is invalid. Only some inconsistencies are detected
//     and reported.
//   - [base.ErrSession] in other cases.
func (agent *LoopbackRecordAgent) Step(ctx context.Context, chunk database.Chunk) error {
	conversation := agent.getOrMakeConversation(types.ConversationID(chunk.StreamID))
	stream := conversation.getOrMakeStream(chunk.Slot)

	select {
	case stream.inputCh <- chunk:
	case <-agent.sessionCtx.Done():
	case <-ctx.Done():
		agent.cancel(context.Cause(ctx))
		return ctx.Err()
	}

	select {
	case <-stream.ackCh:
	case <-agent.sessionCtx.Done():
	case <-ctx.Done():
		agent.cancel(context.Cause(ctx))
		return ctx.Err()
	}

	if agent.sessionCtx.Err() != nil {
		return context.Cause(agent.sessionCtx)
	}

	return nil
}

// Ends and saves the recorded playbook.
//
// Possible error codes:
//   - [base.ErrSessionNotFound] if session is not active.
//   - [base.ErrSession] in other cases.
func (agent *LoopbackRecordAgent) SavePlaybook(ctx context.Context) error {
	return agent.recordClient.SavePlaybook(ctx, agent.sessionID)
}

// Cancels internal context, blocks until all remaining streams terminate.
func (agent *LoopbackRecordAgent) Close() {
	agent.cancel(nil)
	agent.wg.Wait()
}

func (agent *LoopbackRecordAgent) getOrMakeConversation(conversationID types.ConversationID) *conversationRecordingHandle {
	agent.mutex.Lock()
	defer agent.mutex.Unlock()

	conversation, ok := agent.conversations[conversationID]
	if !ok {
		conversation = &conversationRecordingHandle{
			id:      conversationID,
			agent:   agent,
			streams: make(map[types.Slot]*streamRecordingHandle),
		}

		agent.conversations[conversationID] = conversation
	}

	return conversation
}

func (agent *LoopbackRecordAgent) deleteConversation(conversationID types.ConversationID) {
	agent.mutex.Lock()
	defer agent.mutex.Unlock()

	delete(agent.conversations, conversationID)
}

type conversationRecordingHandle struct {
	id    types.ConversationID
	agent *LoopbackRecordAgent

	mutex   sync.Mutex
	client  *client.ConversationRecorderClient
	streams map[types.Slot]*streamRecordingHandle
}

func (h *conversationRecordingHandle) getConversationClient(ctx context.Context) (*client.ConversationRecorderClient, error) {
	h.mutex.Lock()
	defer h.mutex.Unlock()

	if h.client != nil {
		return h.client, nil
	}

	conversationClient, err := h.agent.recordClient.StartNewConversation(ctx, h.agent.sessionID)
	if err != nil {
		return nil, err
	}

	h.client = conversationClient
	return conversationClient, nil
}

func (h *conversationRecordingHandle) getOrMakeStream(slot types.Slot) *streamRecordingHandle {
	h.mutex.Lock()
	defer h.mutex.Unlock()

	stream, ok := h.streams[slot]
	if !ok {
		stream = &streamRecordingHandle{
			conversationID:     h.id,
			slot:               slot,
			conversationHandle: h,
			agent:              h.agent,
			inputCh:            make(chan database.Chunk),
			ackCh:              make(chan struct{}),
		}

		h.streams[slot] = stream
		h.agent.wg.Go(stream.mainloop)
	}

	return stream
}

func (h *conversationRecordingHandle) deleteStream(slot types.Slot) {
	h.mutex.Lock()
	defer h.mutex.Unlock()

	delete(h.streams, slot)
}

type streamRecordingHandle struct {
	conversationID     types.ConversationID
	slot               types.Slot
	conversationHandle *conversationRecordingHandle
	agent              *LoopbackRecordAgent
	inputCh            chan database.Chunk
	ackCh              chan struct{}
}

func (c *streamRecordingHandle) mainloop() {
	defer func() {
		if err := recover(); err != nil {
			c.agent.cancel(fmt.Errorf("panic: %v\n%s", err, debug.Stack()))
		}
	}()

	defer close(c.ackCh)

	var streamClient *client.StreamRecorderClient
	var msgClient *client.MessageRecorderClient
	defer func() {
		if msgClient != nil {
			_ = msgClient.Close()
		}
	}()
	cancel := func(chunk *database.Chunk, err error) {
		var sequenceNumber types.SequenceNumber
		if chunk != nil {
			sequenceNumber = chunk.SequenceNumber
		}

		c.agent.cancel(
			fmt.Errorf(
				"LoopbackRecordAgent (SequenceNumber=%d): %w",
				sequenceNumber,
				err,
			),
		)
	}

	conversationClient, err := c.conversationHandle.getConversationClient(c.agent.sessionCtx)
	if err != nil {
		cancel(nil, err)
		return
	}

	for {
		select {
		case <-c.agent.sessionCtx.Done():
			return
		case chunk := <-c.inputCh:
			if streamClient == nil {
				if chunk.MsgNumber != 0 {
					cancel(&chunk, ErrChunkInconsistency)
					return
				}

				var err error
				streamClient, err = conversationClient.StartNewStream(c.agent.sessionCtx, c.slot)
				if err != nil {
					cancel(&chunk, err)
					return
				}
			}

			if msgClient == nil {
				if chunk.ChunkNumber != 0 {
					cancel(&chunk, ErrChunkInconsistency)
					return
				}

				msgClient = streamClient.RecordMessage(
					c.agent.sessionCtx,
					chunk.Sender,
					chunk.Receiver,
				)
			} else if chunk.ChunkNumber == 0 {
				cancel(&chunk, ErrChunkInconsistency)
				return
			}

			_, err := msgClient.Write([]byte(chunk.Data))
			if err != nil {
				cancel(&chunk, err)
				return
			}

			if chunk.EndOfMessage {
				if err := msgClient.Close(); err != nil {
					cancel(&chunk, err)
					return
				}

				msgClient = nil
			}

			if chunk.EndOfStream {
				if !chunk.EndOfMessage {
					cancel(&chunk, ErrChunkInconsistency)
					return
				}

				if err := streamClient.Finalize(c.agent.sessionCtx); err != nil {
					cancel(&chunk, err)
					return
				}

				streamClient = nil

				// Delete the stream early on to avoid a potential deadlock in
				// [LoopbackRecordAgent.Step]. This can only happen when input
				// chunks are invalid (same stream started multiple times).
				c.conversationHandle.deleteStream(c.slot)
			}

			if chunk.EndOfConversation {
				c.agent.deleteConversation(c.conversationID)
				if err := conversationClient.Finalize(c.agent.sessionCtx); err != nil {
					cancel(&chunk, err)
					return
				}
			}

			select {
			case c.ackCh <- struct{}{}:
			case <-c.agent.sessionCtx.Done():
				return
			}

			if chunk.EndOfStream {
				return
			}
		}
	}
}
