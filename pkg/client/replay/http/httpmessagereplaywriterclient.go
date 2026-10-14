package http

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"runtime/debug"
	"sync"
	"sync/atomic"
	"time"

	commonapi "github.com/ivknv/netpb/pkg/api/openapi/common"
	replayapi "github.com/ivknv/netpb/pkg/api/openapi/replay/client"
	"github.com/ivknv/netpb/pkg/client/replay"
	"github.com/ivknv/netpb/pkg/types"
)

// HTTPMessageReplayWriterClient is an implementation of [io.WriteCloser] that
// allows writing a message within a replay session.
type HTTPMessageReplayWriterClient struct {
	ctx                  context.Context
	httpClient           *replayapi.ClientWithResponses
	sessionKey           types.ReplaySessionKey
	conversationReplayID types.ConversationReplayID
	slot                 types.Slot
	queryDelay           *time.Duration

	sendResult        atomic.Pointer[sendMessageResult]
	endOfStream       bool
	endOfConversation bool

	writer *io.PipeWriter
	wg     sync.WaitGroup
}

// Write writes data into an internal buffer and send it to the replay server.
//
// Possible error codes:
//   - [ErrChunkMismatch] if sent chunks did not match the server's expectation.
//   - [ErrReplayStalled] if the replay session stalls while waiting for the next chunk.
//   - [ErrSessionNotFound] if replay session is not found.
//   - [ErrConversationNotFound] if the conversation replay is not found.
func (client *HTTPMessageReplayWriterClient) Write(buf []byte) (int, error) {
	if err := client.checkSendResult(); err != nil {
		return 0, err
	}

	if client.writer == nil {
		pipeReader, pipeWriter := io.Pipe()

		client.writer = pipeWriter

		client.wg.Go(func() {
			defer func() {
				if err := recover(); err != nil {
					client.sendResult.Store(&sendMessageResult{
						Err: fmt.Errorf("panic: %v\n%s", err, debug.Stack()),
					})
				}
			}()

			defer func() { _ = pipeReader.Close() }()

			var queryDelayMs *int64
			if client.queryDelay != nil {
				queryDelayMs = new(client.queryDelay.Milliseconds())
			}

			resp, err := client.httpClient.SendMessageWithBodyWithResponse(
				client.ctx,
				commonapi.SessionKey(client.sessionKey),
				replayapi.ConversationReplayID(client.conversationReplayID),
				commonapi.Slot(client.slot),
				&replayapi.SendMessageParams{
					EndOfStream:       new(client.endOfStream),
					EndOfConversation: new(client.endOfConversation),
					QueryDelayMs:      queryDelayMs,
				},
				"application/octet-stream",
				pipeReader,
			)
			client.sendResult.Store(&sendMessageResult{Response: resp, Err: err})
		})
	}

	return client.writer.Write(buf)
}

// Close ends the current outgoing message and wait for the server's response.
//
// Possible error codes:
//   - [ErrChunkMismatch] if sent chunks did not match the server's expectation.
//   - [ErrReplayStalled] if the replay session stalls while waiting for the next chunk.
//   - [ErrSessionNotFound] if replay session is not found.
//   - [ErrConversationNotFound] if the conversation replay is not found.
func (client *HTTPMessageReplayWriterClient) Close() error {
	if client.writer != nil {
		if err := client.writer.Close(); err != nil {
			return err
		}

		client.writer = nil
	}

	client.wg.Wait()
	err := client.checkSendResult()
	if err != nil {
		return err
	}

	return nil
}

// EndOfStream returns true if the message marks end of the stream.
func (client *HTTPMessageReplayWriterClient) EndOfStream() bool {
	return client.endOfStream
}

// EndOfConversation returns true if the message marks end of the
// conversation.
func (client *HTTPMessageReplayWriterClient) EndOfConversation() bool {
	return client.endOfConversation
}

func (client *HTTPMessageReplayWriterClient) checkSendResult() error {
	result := client.sendResult.Load()
	if result == nil {
		return nil
	}

	if client.writer != nil {
		_ = client.writer.Close()
		client.writer = nil
	}

	client.sendResult.Store(nil)

	if result.Err != nil {
		return fmt.Errorf("MessageReplayWriterClient.checkSendResult: %w", result.Err)
	}

	if result.Response.JSON409 != nil {
		return convertErrorObject(result.Response.JSON409)
	}

	if result.Response.JSON404 != nil {
		return convertErrorObject(result.Response.JSON404)
	}

	if result.Response.JSON400 != nil {
		return convertErrorObject(result.Response.JSON400)
	}

	if result.Response.StatusCode() != http.StatusNoContent {
		return fmt.Errorf(
			"MessageReplayWriterClient.checkSendResult: %w",
			&replay.UnexpectedStatusError{StatusCode: result.Response.StatusCode()},
		)
	}

	return nil
}

type sendMessageResult struct {
	Response *replayapi.SendMessageResp
	Err      error
}
