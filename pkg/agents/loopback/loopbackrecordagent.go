package loopback

import (
	"context"
	"fmt"
	"net/http"
	"runtime/debug"
	"sync"

	"github.com/ivknv/netpb/pkg/client"
	"github.com/ivknv/netpb/pkg/database"
)

// A netpb record agent implementation that simply records input chunks. This
// is only useful for testing purposes since it essentially just creates a copy
// of another existing database.
type LoopbackRecordAgent struct {
	sessionCtx context.Context
	cancel     context.CancelCauseFunc

	mutex sync.Mutex
	wg    sync.WaitGroup

	recordClient  *base.RecordClient
	conversations map[int64]*conversationRecordingHandle
}

// Creates a new [LoopbackRecordAgent] instance and begins the record session.
// ctx is used only for sending a request for starting the session, it is
// not used for the rest of the session.
//
// After the session is started, it can be stepped through one chunk at
// a time using [LoopbackRecordAgent.Step]. When the session is done or in a
// failed state it, [LoopbackRecordAgent.Save] or [LoopbackRecordAgent.Cancel]
// should be called respectively. After all that, [LoopbackRecordAgent]
// must be finalized using [LoopbackRecordAgent.Close].
//
// Can fail with [base.ErrSession].
func StartLoopbackRecord(
	ctx context.Context,
	baseURL string,
	httpclient *http.Client,
	config base.RecordClientConfig,
) (*LoopbackRecordAgent, error) {
	client, err := base.StartRecordSession(ctx, baseURL, httpclient, config)
	if err != nil {
		return nil, err
	}

	sessionCtx, cancel := context.WithCancelCause(context.Background())

	return &LoopbackRecordAgent{
		sessionCtx:    sessionCtx,
		cancel:        cancel,
		recordClient:  client,
		conversations: make(map[int64]*conversationRecordingHandle),
	}, nil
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

// Ends and saves the record session.
//
// Possible error codes:
//   - [base.ErrSessionNotFound] if session is not active.
//   - [base.ErrSession] in other cases.
func (agent *LoopbackRecordAgent) Save(ctx context.Context) error {
	return agent.recordClient.Save(ctx)
}

// Cancels record session.
//
// Possible error codes:
//   - [base.ErrSessionNotFound] if session is not active.
//   - [base.ErrSession] in other cases.
func (agent *LoopbackRecordAgent) Cancel(ctx context.Context) error {
	return agent.recordClient.Cancel(ctx)
}

// Closes the session. Cancels internal context, blocks until all remaining
// conversations terminate.
func (agent *LoopbackRecordAgent) Close() error {
	agent.cancel(nil)
	agent.wg.Wait()

	return nil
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

	var conversationClient *base.ConversationRecorderClient
	var flowClient *base.FlowRecorderClient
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

				flowClient = conversationClient.RecordFlow(
					c.agent.sessionCtx,
					chunk.Sender,
					chunk.Receiver,
				)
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

				if err := conversationClient.End(c.agent.sessionCtx); err != nil {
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
