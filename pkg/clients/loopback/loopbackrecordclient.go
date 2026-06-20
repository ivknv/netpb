package loopback

import (
	"context"
	"fmt"
	"runtime/debug"
	"sync"

	"github.com/ivknv/netpb/pkg/clients/base"
	"github.com/ivknv/netpb/pkg/database"
	"google.golang.org/grpc"
)

// A netpb record client implementation that simply records input chunks. This
// is only useful for testing purposes since it essentially just creates a copy
// of another existing database.
type LoopbackRecordClient struct {
	sessionCtx context.Context
	cancel     context.CancelCauseFunc

	mutex sync.Mutex
	wg    sync.WaitGroup

	recordClient  *base.RecordClient
	conversations map[int64]*conversationRecordingHandle
}

// Creates a new [LoopbackRecordClient] instance and begins the record session.
// ctx is used only for sending a gRPC request for starting the session, it is
// not used for the rest of the session.
//
// After the session is started, it can be stepped through one chunk at
// a time using [LoopbackRecordClient.Step]. When the session is done or in a
// failed state it, [LoopbackRecordClient.Save] or [LoopbackRecordClient.Cancel]
// should be called respectively. After all that, [LoopbackRecordClient]
// must be finalized using [LoopbackRecordClient.Close].
//
// Can fail with a gRPC error.
func StartLoopbackRecord(
	ctx context.Context,
	conn *grpc.ClientConn,
	config base.RecordClientConfig,
) (*LoopbackRecordClient, error) {
	client, err := base.StartRecordSession(conn, ctx, config)
	if err != nil {
		return nil, err
	}

	sessionCtx, cancel := context.WithCancelCause(context.Background())

	return &LoopbackRecordClient{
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
//   - other gRPC errors.
func (client *LoopbackRecordClient) Step(ctx context.Context, chunk database.Chunk) error {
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

// Ends and saves the record session.
//
// Possible error codes:
//   - [base.ErrSessionNotFound] if session is not active.
//   - other gRPC errors.
func (client *LoopbackRecordClient) Save(ctx context.Context) error {
	return client.recordClient.Save(ctx)
}

// Cancels record session.
//
// Possible error codes:
//   - [base.ErrSessionNotFound] if session is not active.
//   - other gRPC errors.
func (client *LoopbackRecordClient) Cancel(ctx context.Context) error {
	return client.recordClient.Cancel(ctx)
}

// Closes the session. Cancels internal context, blocks until all remaining
// conversations terminate.
func (client *LoopbackRecordClient) Close() error {
	client.cancel(nil)
	client.wg.Wait()

	return nil
}

func (client *LoopbackRecordClient) getOrMakeConversation(conversationID int64) *conversationRecordingHandle {
	client.mutex.Lock()
	defer client.mutex.Unlock()

	conv, ok := client.conversations[conversationID]
	if !ok {
		conv = &conversationRecordingHandle{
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

func (client *LoopbackRecordClient) deleteConversation(conversationID int64) {
	client.mutex.Lock()
	defer client.mutex.Unlock()

	delete(client.conversations, conversationID)
}

type conversationRecordingHandle struct {
	id             int64
	loopbackClient *LoopbackRecordClient
	inputCh        chan database.Chunk
	ackCh          chan struct{}
}

func (c *conversationRecordingHandle) mainloop() {
	defer func() {
		if r := recover(); r != nil {
			c.loopbackClient.cancel(fmt.Errorf("panic: %v\n%s", r, debug.Stack()))
		}
	}()

	defer close(c.ackCh)

	var conversationClient *base.ConversationRecorderClient
	var flowClient *base.FlowRecorderClient
	defer func() {
		if flowClient != nil {
			flowClient.Close()
		}
	}()

	cancel := func(chunk *database.Chunk, err error) {
		c.loopbackClient.cancel(
			fmt.Errorf(
				"LoopbackRecordClient (SequenceNumber=%d): %w",
				chunk.SequenceNumber,
				err,
			),
		)
	}

	for {
		select {
		case <-c.loopbackClient.sessionCtx.Done():
			return
		case chunk := <-c.inputCh:
			if conversationClient == nil {
				if !chunk.StartOfConversation {
					cancel(&chunk, ErrChunkInconsistency)
					return
				}

				var err error
				conversationClient, err = c.loopbackClient.recordClient.NewConversation(
					c.loopbackClient.sessionCtx,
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

				var err error
				flowClient, err = conversationClient.RecordFlow(
					c.loopbackClient.sessionCtx,
					chunk.Sender,
					chunk.Receiver,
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

				if err := conversationClient.End(c.loopbackClient.sessionCtx); err != nil {
					cancel(&chunk, err)
					return
				}

				conversationClient = nil

				// Delete the conversation early on to avoid a potential
				// deadlock in [LoopbackRecordClient.Step]. This can only
				// happen when input chunks are invalid (same conversation
				// started multiple times).
				c.loopbackClient.deleteConversation(c.id)
			}

			select {
			case c.ackCh <- struct{}{}:
			case <-c.loopbackClient.sessionCtx.Done():
				return
			}

			if chunk.EndOfConversation {
				return
			}
		}
	}
}
