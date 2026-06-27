package loopback

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net/http"
	"runtime/debug"
	"slices"
	"sync"
	"time"

	"github.com/ivknv/netpb/pkg/client"
	"github.com/ivknv/netpb/pkg/database"
)

// A netpb replay agent implementation that uses an existing pre-recorded
// playbook and sends chunks matching the configured agent roles to the replay
// server. Chunks received from the replay server are compared against the
// input chunks. This agent is designed primarily for testing netpb's replay
// capabilities. Input chunks are all the chunks from the pre-recorded
// playbook, not just the ones matching the agent roles.
type LoopbackReplayAgent struct {
	sessionCtx context.Context
	cancel     context.CancelCauseFunc

	mutex sync.Mutex
	wg    sync.WaitGroup

	replayClient  *base.ReplayClient
	conversations map[int64]*conversationReplayHandle

	roles []string
}

type LoopbackReplayAgentConfig struct {
	// See [base.ReplayClientConfig.SessionName]
	SessionName string

	// See [base.ReplayClientConfig.StallTimeout]
	StallTimeout time.Duration

	// List if roles the agent will assume and act on behalf of. This affects
	// how the agent determines which chunk must be sent or received and
	// compared from the server instead.
	Roles []string
}

// Creates a new [LoopbackReplayAgent] instance and begins the replay session.
// ctx is used only for sending a request for starting the session, it is
// not used for the rest of the session.
//
// After the replay session is started, it can be stepped through one chunk at
// a time using [LoopbackReplayAgent.Step]. When the session is done or in a
// failed state it, [LoopbackReplayAgent.End] or [LoopbackReplayAgent.Cancel]
// should be called respectively. After all that, [LoopbackReplayAgent]
// must be finalized using [LoopbackReplayAgent.Close].
//
// Can fail with a [base.ErrSession].
func StartLoopbackReplay(
	ctx context.Context,
	baseURL string,
	httpclient *http.Client,
	config LoopbackReplayAgentConfig,
) (*LoopbackReplayAgent, error) {
	client, err := base.StartReplaySession(ctx, baseURL, httpclient, base.ReplayClientConfig{
		SessionName:  config.SessionName,
		StallTimeout: config.StallTimeout,
	})
	if err != nil {
		return nil, err
	}

	sessionCtx, cancel := context.WithCancelCause(context.Background())

	return &LoopbackReplayAgent{
		sessionCtx:    sessionCtx,
		cancel:        cancel,
		replayClient:  client,
		conversations: make(map[int64]*conversationReplayHandle),
		roles:         config.Roles,
	}, nil
}

// Steps one chunk through the replay session. Flow direction is determined by
// comparing the [database.Chunk.Sender]/[database.Chunk.Receiver] fields
// against the configured agent roles ([LoopbackReplayAgentConfig.Roles]).
// ctx can be used to canceling the step.
//
// Note: canceling ctx will also cancel whole session's context, which may
// break the replay session if it's continued afterwards.
//
// Some of the chunk fields are unused (such as the hash) and cannot be fully
// validated. It is presumed that input data is valid and consistent.
//
// If successful, returns nothing. If an error is returned, the session must be
// canceled and closed.
//
// Possible error codes:
//   - [base.ErrMismatch] when a chunk mismatch is detected.
//   - [base.ErrSessionNotFound] when the replay session is not active.
//   - [ErrAmbiguousDirection] when flow direction is ambiguous because of
//     misconfigured agent roles (sender and seceiver fields both match
//     configured agent roles).
//   - [ErrNoAgentRoleMatched] when neither chunk's sender nor receiver fields
//     match any of configured agent roles.
//   - [ErrChunkInconsistency] when an inconsistency is detected in the input
//     chunk (e.g. unexpected value of [database.Chunk.StartOfConversation]),
//     this means the chunk is invalid. Only some inconsistencies are detected
//     and reported.
//   - [base.ErrSession] in other cases.
func (agent *LoopbackReplayAgent) Step(ctx context.Context, chunk database.Chunk) error {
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

// End the replay session. If the session is not done, the method fails.
//
// Possible error codes:
//   - [base.ErrSessionNotFound] if session is not active.
//   - [base.ErrSessionNotDone] if session is not done yet.
//   - [base.ErrSession] in other cases.
func (agent *LoopbackReplayAgent) End(ctx context.Context) error {
	return agent.replayClient.End(ctx)
}

// Cancels the session.
//
// Possible error codes:
//   - [base.ErrSessionNotFound] if session is not active.
//   - [base.ErrSession] in other cases.
func (agent *LoopbackReplayAgent) Cancel(ctx context.Context) error {
	return agent.replayClient.Cancel(ctx)
}

// Closes the session. Cancels internal context, blocks until all remaining
// conversations terminate.
func (agent *LoopbackReplayAgent) Close() error {
	agent.cancel(nil)
	agent.wg.Wait()

	return nil
}

type conversationReplayHandle struct {
	id      int64
	agent   *LoopbackReplayAgent
	inputCh chan database.Chunk
	ackCh   chan struct{}
}

func (agent *LoopbackReplayAgent) getOrMakeConversation(conversationID int64) *conversationReplayHandle {
	agent.mutex.Lock()
	defer agent.mutex.Unlock()

	conv, ok := agent.conversations[conversationID]
	if !ok {
		conv = &conversationReplayHandle{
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

func (agent *LoopbackReplayAgent) deleteConversation(conversationID int64) {
	agent.mutex.Lock()
	defer agent.mutex.Unlock()

	delete(agent.conversations, conversationID)
}

func (c *conversationReplayHandle) mainloop() {
	defer func() {
		if r := recover(); r != nil {
			c.agent.cancel(fmt.Errorf("panic: %v\n%s", r, debug.Stack()))
		}
	}()

	defer close(c.ackCh)

	var conversationClient *base.ConversationReplayClient
	defer func() {
		if conversationClient != nil {
			_ = conversationClient.Close()
		}
	}()

	cancel := func(chunk *database.Chunk, err error) {
		c.agent.cancel(
			fmt.Errorf(
				"LoopbackReplayAgent (SequenceNumber=%d): %w",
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
			direction := flowDirectionNone
			var agentRole string
			var serverRole string

			if slices.Contains(c.agent.roles, chunk.Sender) {
				direction |= flowDirectionSend
				agentRole = chunk.Sender
				serverRole = chunk.Receiver
			}

			if slices.Contains(c.agent.roles, chunk.Receiver) {
				if direction != flowDirectionNone {
					cancel(&chunk, ErrAmbiguousDirection)
					return
				}

				direction |= flowDirectionRecv
				agentRole = chunk.Receiver
				serverRole = chunk.Sender
			}

			if direction == flowDirectionNone {
				cancel(&chunk, ErrNoAgentRoleMatched)
				return
			}

			if conversationClient == nil {
				if !chunk.StartOfConversation {
					cancel(&chunk, ErrChunkInconsistency)
					return
				}

				conversationClient = c.agent.replayClient.ReplayConversation(
					c.agent.sessionCtx,
					agentRole,
					serverRole,
				)
			}

			switch direction {
			case flowDirectionSend:
				if _, err := conversationClient.Write(chunk.Data); err != nil {
					cancel(&chunk, err)
					return
				}

				if chunk.Final {
					if err := conversationClient.FinalizeWrite(); err != nil {
						cancel(&chunk, err)
						return
					}
				}
			case flowDirectionRecv:
				buf := make([]byte, len(chunk.Data))
				n, err := conversationClient.Read(buf)
				if err != nil && err != io.EOF {
					cancel(&chunk, err)
					return
				}

				if !bytes.Equal(buf[:n], chunk.Data) {
					cancel(&chunk, fmt.Errorf("%w: received chunk doesn't match", base.ErrMismatch))
					return
				}
			}

			isDone := chunk.EndOfConversation
			if isDone {
				// Delete the conversation early on to avoid a potential
				// deadlock in [LoopbackReplayAgent.Step]. This can only
				// happen when input chunks are invalid (same conversation
				// started multiple times).
				c.agent.deleteConversation(c.id)
			}

			select {
			case c.ackCh <- struct{}{}:
			case <-c.agent.sessionCtx.Done():
				return
			}

			if isDone {
				return
			}
		}
	}
}

type flowDirection uint

const (
	flowDirectionNone flowDirection = 0
	flowDirectionSend flowDirection = 1
	flowDirectionRecv flowDirection = 2
)
