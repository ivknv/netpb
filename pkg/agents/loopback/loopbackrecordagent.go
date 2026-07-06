package loopback

import (
	"context"
	"encoding/json"
	"fmt"
	"runtime/debug"
	"sync"

	"github.com/ivknv/netpb/pkg/client"
	"github.com/ivknv/netpb/pkg/database"
)

// A netpb record agent implementation that simply records input chunks. This
// is only useful for testing purposes since it essentially just creates a copy
// of another existing database.
type LoopbackRecordAgent struct {
	sessionID  int64
	sessionCtx context.Context
	cancel     context.CancelCauseFunc

	mutex sync.Mutex
	wg    sync.WaitGroup

	recordClient  *client.RecordClient
	conversations map[int64]*conversationRecordingHandle
}

// Creates a new [LoopbackRecordAgent] instance that will use the provided
// record client and session ID to interact with the server.
func NewLoopbackRecordAgent(recordClient *client.RecordClient, sessionID int64) *LoopbackRecordAgent {
	sessionCtx, cancel := context.WithCancelCause(context.Background())

	return &LoopbackRecordAgent{
		sessionID:     sessionID,
		sessionCtx:    sessionCtx,
		cancel:        cancel,
		recordClient:  recordClient,
		conversations: make(map[int64]*conversationRecordingHandle),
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
//     chunk (e.g. unexpected value of [database.Chunk.StartOfConversation]),
//     this means the chunk is invalid. Only some inconsistencies are detected
//     and reported.
//   - [base.ErrSession] in other cases.
func (agent *LoopbackRecordAgent) Step(ctx context.Context, chunk database.Chunk) error {
	conv := agent.getOrMakeConversation(chunk.ConversationID)

	select {
	case conv.inputCh <- chunk:
	case <-agent.sessionCtx.Done():
	case <-ctx.Done():
		agent.cancel(context.Cause(ctx))
		return ctx.Err()
	}

	select {
	case <-conv.ackCh:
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

// Cancels internal context, blocks until all remaining conversations terminate.
func (agent *LoopbackRecordAgent) Close() {
	agent.cancel(nil)
	agent.wg.Wait()
}

func (agent *LoopbackRecordAgent) getOrMakeConversation(conversationID int64) *conversationRecordingHandle {
	agent.mutex.Lock()
	defer agent.mutex.Unlock()

	conv, ok := agent.conversations[conversationID]
	if !ok {
		conv = &conversationRecordingHandle{
			id:      conversationID,
			agent:   agent,
			inputCh: make(chan database.Chunk),
			ackCh:   make(chan struct{}),
		}

		agent.conversations[conversationID] = conv
		agent.wg.Go(conv.mainloop)
	}

	return conv
}

func (agent *LoopbackRecordAgent) deleteConversation(conversationID int64) {
	agent.mutex.Lock()
	defer agent.mutex.Unlock()

	delete(agent.conversations, conversationID)
}

type conversationRecordingHandle struct {
	id      int64
	agent   *LoopbackRecordAgent
	inputCh chan database.Chunk
	ackCh   chan struct{}
}

func (c *conversationRecordingHandle) mainloop() {
	defer func() {
		if r := recover(); r != nil {
			c.agent.cancel(fmt.Errorf("panic: %v\n%s", r, debug.Stack()))
		}
	}()

	defer close(c.ackCh)

	var conversationClient *client.ConversationRecorderClient
	var flowClient *client.FlowRecorderClient
	defer func() {
		if flowClient != nil {
			_ = flowClient.Close()
		}
	}()

	cancel := func(chunk *database.Chunk, err error) {
		c.agent.cancel(
			fmt.Errorf(
				"LoopbackRecordAgent (SequenceNumber=%d): %w",
				chunk.SequenceNumber,
				err,
			),
		)
	}

	for {
		select {
		case <-c.agent.sessionCtx.Done():
			return
		case chunk := <-c.inputCh:
			if conversationClient == nil {
				if !chunk.StartOfConversation {
					cancel(&chunk, ErrChunkInconsistency)
					return
				}

				var err error
				conversationClient, err = c.agent.recordClient.NewConversation(
					c.agent.sessionCtx,
					c.agent.sessionID,
					chunk.Label,
				)
				if err != nil {
					cancel(&chunk, err)
					return
				}
			}

			if flowClient == nil {
				if chunk.ChunkNumber != 0 {
					cancel(&chunk, ErrChunkInconsistency)
					return
				}

				var info map[string]any
				if len(chunk.Info) != 0 {
					if err := json.Unmarshal([]byte(chunk.Info), &info); err != nil {
						cancel(&chunk, err)
						return
					}
				} else {
					info = make(map[string]any)
				}

				var err error
				flowClient, err = conversationClient.StartNewFlow(
					c.agent.sessionCtx,
					chunk.Sender,
					chunk.Receiver,
					info,
				)
				if err != nil {
					cancel(&chunk, err)
					return
				}
			} else if chunk.ChunkNumber == 0 {
				cancel(&chunk, ErrChunkInconsistency)
				return
			}

			_, err := flowClient.Write(chunk.Data)
			if err != nil {
				cancel(&chunk, err)
				return
			}

			if chunk.Final {
				if err := flowClient.Close(); err != nil {
					cancel(&chunk, err)
					return
				}

				flowClient = nil
			}

			if chunk.EndOfConversation {
				if !chunk.Final {
					cancel(&chunk, ErrChunkInconsistency)
					return
				}

				if err := conversationClient.Finalize(c.agent.sessionCtx); err != nil {
					cancel(&chunk, err)
					return
				}

				conversationClient = nil

				// Delete the conversation early on to avoid a potential
				// deadlock in [LoopbackRecordClient.Step]. This can only
				// happen when input chunks are invalid (same conversation
				// started multiple times).
				c.agent.deleteConversation(c.id)
			}

			select {
			case c.ackCh <- struct{}{}:
			case <-c.agent.sessionCtx.Done():
				return
			}

			if chunk.EndOfConversation {
				return
			}
		}
	}
}
