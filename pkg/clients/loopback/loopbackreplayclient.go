package loopback

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"runtime/debug"
	"slices"
	"sync"
	"time"

	"github.com/ivknv/netpb/pkg/clients/base"
	"github.com/ivknv/netpb/pkg/database"
	"google.golang.org/grpc"
)

// A gRPC client implementation that uses an existing pre-recorded session and
// sends chunks matching the configured client roles to the replay server.
// Chunks received from the replay server are compared against the input chunks.
// This client is designed primarily for testing netpb's replay capabilities.
// Input chunks are all the chunks from the pre-recorded session, not just the
// ones matching the client roles.
type LoopbackReplayClient struct {
	sessionCtx context.Context
	cancel     context.CancelCauseFunc

	mutex sync.Mutex
	wg    sync.WaitGroup

	replayClient  *base.ReplayClient
	conversations map[int64]*conversationReplayHandle

	roles []string
}

type LoopbackReplayClientConfig struct {
	// See [base.ReplayClientConfig.SessionName]
	SessionName string

	// See [base.ReplayClientConfig.StallTimeout]
	StallTimeout time.Duration

	// List if roles the client will assume and act on behalf of. This affects
	// how the client determines which chunk must be sent or received and
	// compared from the server instead.
	Roles []string
}

// Creates a new [LoopbackReplayClient] instance and begins the replay session.
// ctx is used only for sending a gRPC request for starting the session, it is
// not used for the rest of the session.
//
// After the replay session is started, it can be stepped through one chunk at
// a time using [LoopbackReplayClient.Step]. When the session is done or in a
// failed state it, [LoopbackReplayClient.End] or [LoopbackReplayClient.Cancel]
// should be called respectively. After all that, [LoopbackReplayClient]
// must be finalized using [LoopbackReplayClient.Close].
//
// Can fail with a gRPC error.
func StartLoopbackReplay(
	ctx context.Context,
	conn *grpc.ClientConn,
	config LoopbackReplayClientConfig,
) (*LoopbackReplayClient, error) {
	client, err := base.StartReplaySession(conn, ctx, base.ReplayClientConfig{
		SessionName:  config.SessionName,
		StallTimeout: config.StallTimeout,
	})
	if err != nil {
		return nil, err
	}

	sessionCtx, cancel := context.WithCancelCause(context.Background())

	return &LoopbackReplayClient{
		sessionCtx:    sessionCtx,
		cancel:        cancel,
		replayClient:  client,
		conversations: make(map[int64]*conversationReplayHandle),
		roles:         config.Roles,
	}, nil
}

// Steps one chunk through the replay session. Flow direction is determined by
// comparing the [database.Chunk.Sender]/[database.Chunk.Receiver] fields
// against the configured client roles ([LoopbackReplayClientConfig.Roles]).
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
//     misconfigured client roles (sender and seceiver fields both match
//     configured client roles).
//   - [ErrNoClientRoleMatched] when neither chunk's sender nor receiver fields
//     match any of configured client roles.
//   - [ErrChunkInconsistency] when an inconsistency is detected in the input
//     chunk (e.g. unexpected value of [database.Chunk.StartOfConversation]),
//     this means the chunk is invalid. Only some inconsistencies are detected
//     and reported.
//   - other gRPC errors.
func (client *LoopbackReplayClient) Step(ctx context.Context, chunk database.Chunk) error {
	conv := client.getOrMakeConversation(chunk.ConversationID)

	select {
	case conv.inputCh <- chunk:
	case <-client.sessionCtx.Done():
	case <-ctx.Done():
		client.cancel(context.Cause(ctx))
		return ctx.Err()
	}

	select {
	case <-conv.ackCh:
	case <-client.sessionCtx.Done():
	case <-ctx.Done():
		client.cancel(context.Cause(ctx))
		return ctx.Err()
	}

	if client.sessionCtx.Err() != nil {
		return context.Cause(client.sessionCtx)
	}

	return nil
}

// End the replay session. If the session is not done, the method fails.
//
// Possible error codes:
//   - [base.ErrSessionNotFound] if session is not active.
//   - [base.ErrSessionNotDone] if session is not done yet.
//   - other gRPC errors.
func (client *LoopbackReplayClient) End(ctx context.Context) error {
	return client.replayClient.End(ctx)
}

// Cancels the session.
//
// Possible error codes:
//   - [base.ErrSessionNotFound] if session is not active.
//   - other gRPC errors.
func (client *LoopbackReplayClient) Cancel(ctx context.Context) error {
	return client.replayClient.Cancel(ctx)
}

// Closes the session. Cancels internal context, blocks until all remaining
// conversations terminate.
func (client *LoopbackReplayClient) Close() error {
	client.cancel(nil)
	client.wg.Wait()

	return nil
}

type conversationReplayHandle struct {
	id             int64
	loopbackClient *LoopbackReplayClient
	inputCh        chan database.Chunk
	ackCh          chan struct{}
}

func (client *LoopbackReplayClient) getOrMakeConversation(conversationID int64) *conversationReplayHandle {
	client.mutex.Lock()
	defer client.mutex.Unlock()

	conv, ok := client.conversations[conversationID]
	if !ok {
		conv = &conversationReplayHandle{
			id:             conversationID,
			loopbackClient: client,
			inputCh:        make(chan database.Chunk),
			ackCh:          make(chan struct{}),
		}

		client.conversations[conversationID] = conv
		client.wg.Go(conv.mainloop)
	}

	return conv
}

func (client *LoopbackReplayClient) deleteConversation(conversationID int64) {
	client.mutex.Lock()
	defer client.mutex.Unlock()

	delete(client.conversations, conversationID)
}

func (c *conversationReplayHandle) mainloop() {
	defer func() {
		if r := recover(); r != nil {
			c.loopbackClient.cancel(fmt.Errorf("panic: %v\n%s", r, debug.Stack()))
		}
	}()

	defer close(c.ackCh)

	var conversationClient *base.ConversationReplayClient
	defer func() {
		if conversationClient != nil {
			conversationClient.Close()
		}
	}()

	for {
		select {
		case <-c.loopbackClient.sessionCtx.Done():
			return
		case chunk := <-c.inputCh:
			direction := base.FlowDirectionNone
			var clientRole string
			var serverRole string

			if slices.Contains(c.loopbackClient.roles, chunk.Sender) {
				direction |= base.FlowDirectionSend
				clientRole = chunk.Sender
				serverRole = chunk.Receiver
			}

			if slices.Contains(c.loopbackClient.roles, chunk.Receiver) {
				if direction != base.FlowDirectionNone {
					c.loopbackClient.cancel(
						fmt.Errorf(
							"%w (SequenceNumber=%d)",
							ErrAmbiguousDirection,
							chunk.SequenceNumber,
						),
					)
					return
				}

				direction |= base.FlowDirectionRecv
				clientRole = chunk.Receiver
				serverRole = chunk.Sender
			}

			if direction == base.FlowDirectionNone {
				c.loopbackClient.cancel(
					fmt.Errorf(
						"%w (SequenceNumber=%d)",
						ErrNoClientRoleMatched,
						chunk.SequenceNumber,
					),
				)
				return
			}

			if conversationClient == nil {
				if !chunk.StartOfConversation {
					c.loopbackClient.cancel(
						fmt.Errorf(
							"%w (SequenceNumber=%d)",
							ErrChunkInconsistency,
							chunk.SequenceNumber,
						),
					)
					return
				}

				var err error
				conversationClient, err = c.loopbackClient.replayClient.ReplayConversation(
					c.loopbackClient.sessionCtx,
					clientRole,
					serverRole,
				)
				if err != nil {
					c.loopbackClient.cancel(err)
					return
				}
			}

			if conversationClient.Direction()&direction != direction {
				c.loopbackClient.cancel(
					fmt.Errorf(
						"%w: direction mismatch (SequenceNumber=%d)",
						base.ErrMismatch,
						chunk.SequenceNumber,
					),
				)
				return
			}

			switch direction {
			case base.FlowDirectionSend:
				if _, err := conversationClient.Write(chunk.Data); err != nil {
					c.loopbackClient.cancel(err)
					return
				}

				if err := conversationClient.Flush(chunk.Final); err != nil {
					c.loopbackClient.cancel(err)
					return
				}
			case base.FlowDirectionRecv:
				buf := make([]byte, len(chunk.Data))
				n, err := conversationClient.Read(buf)
				if err != nil && err != io.EOF {
					c.loopbackClient.cancel(err)
					return
				}

				if !bytes.Equal(buf[:n], chunk.Data) {
					c.loopbackClient.cancel(
						fmt.Errorf(
							"%w: received chunk doesn't match (SequenceNumber=%d)",
							base.ErrMismatch,
							chunk.SequenceNumber,
						),
					)
					return
				}
			}

			isDone := conversationClient.Direction() == base.FlowDirectionNone
			if isDone {
				// Delete the conversation early on to avoid a potential
				// deadlock in [LoopbackReplayClient.Step]. This can only
				// happen when input chunks are invalid (same conversation
				// started multiple times).
				c.loopbackClient.deleteConversation(c.id)
			}

			if isDone != chunk.EndOfConversation {
				c.loopbackClient.cancel(
					fmt.Errorf(
						"%w (SequenceNumber=%d)",
						ErrChunkInconsistency,
						chunk.SequenceNumber,
					),
				)
				return
			}

			select {
			case c.ackCh <- struct{}{}:
			case <-c.loopbackClient.sessionCtx.Done():
				return
			}

			if isDone {
				return
			}
		}
	}
}
