package client

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"runtime/debug"
	"sync"
	"sync/atomic"

	replayapi "github.com/ivknv/netpb/pkg/api/openapi/replay/client"
)

// High-level client for running conversation replays. Data can be sent or
// received using this client.
//
// If any error occurs throughout the conversation, it should be considered
// failed and must be abandoned. [ConversationReplayClient.Close] should be
// called after the client is no longer needed.
type ConversationReplayClient struct {
	ctx                  context.Context
	httpclient           *replayapi.ClientWithResponses
	sessionID            int64
	conversationReplayID int64
	requireMatch         bool

	agentRole  string
	serverRole string
	label      string

	sendResult atomic.Pointer[sendMessageResult]
	recvResult *http.Response

	writer *io.PipeWriter

	wg sync.WaitGroup

	started bool
}

// Information about the conversation's message
type MessageInfo struct {
	Direction string
}

// Queries information about the conversation replay's current message
// Possible error codes:
//   - [ErrSessionNotFound] no active session was found.
//   - [ErrSession] on any other failure.
func (client *ConversationReplayClient) GetMessageInfo() (*MessageInfo, error) {
	resp, err := client.httpclient.GetMessageInfoWithResponse(
		client.ctx,
		client.sessionID,
		client.conversationReplayID,
	)
	if err != nil {
		return nil, fmt.Errorf(
			"ConversationReplayClient.GetMessageInfo: %w: %w",
			ErrSession,
			err,
		)
	}

	if resp.JSON404 != nil {
		return nil, convertErrorObject(resp.JSON404)
	}

	if resp.JSON409 != nil {
		return nil, convertErrorObject(resp.JSON409)
	}

	if resp.JSON200 != nil {
		return &MessageInfo{Direction: string(resp.JSON200.Direction)}, nil
	}

	return nil, fmt.Errorf(
		"ConversationReplayClient.GetMessageInfo: %w: unexpected status code %v",
		ErrSession,
		resp.StatusCode(),
	)
}

// Write data into an internal buffer and send it to the replay server.
//
// Possible error codes:
//   - [ErrMismatch] sent chunks did not match the server's expectation.
//   - other session-wide errors.
//   - [ErrSession] on any other failure.
func (client *ConversationReplayClient) Write(buf []byte) (int, error) {
	if !client.started {
		if err := client.startConversation(replayapi.Send); err != nil {
			return 0, err
		}
	}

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

			resp, err := client.httpclient.SendMessageWithBodyWithResponse(
				client.ctx,
				client.sessionID,
				client.conversationReplayID,
				"application/octet-stream",
				pipeReader,
			)
			client.sendResult.Store(&sendMessageResult{Response: resp, Err: err})
		})
	}

	return client.writer.Write(buf)
}

// End the current outgoing message and wait for the server's response.
//
// Possible error codes:
//   - [ErrMismatch] sent chunks did not match the server's expectation.
//   - other session-wide errors.
//   - [ErrSession] on any other failure.
func (client *ConversationReplayClient) FinalizeWrite() error {
	if client.writer != nil {
		if err := client.writer.Close(); err != nil {
			return err
		}

		client.writer = nil
	}

	client.wg.Wait()

	if err := client.checkSendResult(); err != nil {
		return err
	}

	return nil
}

// Receive data from the server. Server response is buffered, any time the
// buffer is consumed by this method, new response is queried to populate the
// buffer.
//
// Possible error codes:
//   - [io.EOF] when there's nothing to receive.
//   - [ErrMismatch] if match was required but no message has matched.
//   - other session-wide errors.
//   - [ErrSession] on any other failure.
func (client *ConversationReplayClient) Read(buf []byte) (int, error) {
	if !client.started {
		if err := client.startConversation(replayapi.Receive); err != nil {
			return 0, err
		}

		if client.conversationReplayID == 0 {
			return 0, io.EOF
		}
	}

	if client.recvResult == nil {
		resp, err := client.httpclient.ReceiveMessage(
			client.ctx,
			client.sessionID,
			client.conversationReplayID,
		)
		if err != nil {
			if err == io.ErrUnexpectedEOF {
				if sessionErr := client.getSessionError(); sessionErr != nil {
					return 0, sessionErr
				}

				return 0, err
			}

			return 0, fmt.Errorf("ConversationReplayClient.Read: %w: %w", ErrSession, err)
		}

		if resp.StatusCode == http.StatusNoContent {
			_ = resp.Body.Close()
			return 0, io.EOF
		}

		if resp.StatusCode != http.StatusOK {
			parsed, err := replayapi.ParseReceiveMessageResp(resp)
			if err != nil {
				return 0, fmt.Errorf("ConversationReplayClient.Read: %w: %w", ErrSession, err)
			}

			if parsed.JSON400 != nil {
				return 0, convertErrorObject(parsed.JSON400)
			}

			if parsed.JSON404 != nil {
				return 0, convertErrorObject(parsed.JSON404)
			}

			if parsed.JSON409 != nil {
				return 0, convertErrorObject(parsed.JSON409)
			}

			return 0, fmt.Errorf(
				"ConversationReplayClient.Read: %w: unexpected status code %v",
				ErrSession,
				resp.StatusCode,
			)
		}

		client.recvResult = resp
	}

	n, err := client.recvResult.Body.Read(buf)
	switch err {
	case io.EOF:
		_ = client.recvResult.Body.Close()
		client.recvResult = nil
	case io.ErrUnexpectedEOF:
		if sessionErr := client.getSessionError(); sessionErr != nil {
			return n, sessionErr
		}
	}

	return n, err
}

// Close the conversation stream. If the call fails, [ErrSession] is returned.
func (client *ConversationReplayClient) Close() error {
	var firstErr error
	if client.recvResult != nil {
		firstErr = client.recvResult.Body.Close()
		client.recvResult = nil
	}

	if client.writer != nil {
		if err := client.writer.Close(); err != nil && firstErr == nil {
			firstErr = err
		}
		client.writer = nil
	}

	client.wg.Wait()

	if firstErr != nil {
		return fmt.Errorf("ConversationReplayClient.Close: %w: %w", ErrSession, firstErr)
	}

	return nil
}

// Set a flag that allows incoming message match failures to not be considered
// errors. If set, [ConversationReplayClient.Read] will return [io.EOF] instead
// of [ErrMismatch] (unless there is a session-wide error, of course).
func (client *ConversationReplayClient) DoNotRequireMatch() {
	client.requireMatch = false
}

func (client *ConversationReplayClient) startConversation(direction replayapi.MessageDirection) error {
	requireMatch := client.requireMatch
	if direction != replayapi.Receive {
		requireMatch = true
	}

	labelParam := client.label

	resp, err := client.httpclient.ReplayConversationWithResponse(
		client.ctx,
		client.sessionID,
		&replayapi.ReplayConversationParams{
			AgentRole:        client.agentRole,
			ServerRole:       client.serverRole,
			InitialDirection: direction,
			Label:            &labelParam,
			RequireMatch:     &requireMatch,
		},
	)
	if err != nil {
		return fmt.Errorf("ConversationReplayClient.startConversation: %w: %w", ErrSession, err)
	}

	if resp.JSON404 != nil {
		return convertErrorObject(resp.JSON404)
	}

	if resp.JSON409 != nil {
		return convertErrorObject(resp.JSON409)
	}

	if resp.JSON201 != nil {
		client.conversationReplayID = resp.JSON201.ConversationReplayId
		client.started = true
		return nil
	}

	if resp.StatusCode() == http.StatusNoContent {
		client.started = true
		return nil
	}

	return fmt.Errorf(
		"ConversationReplayClient.startConversation: %w: unexpected status code %v",
		ErrSession,
		resp.StatusCode(),
	)
}

func (client *ConversationReplayClient) checkSendResult() error {
	result := client.sendResult.Load()
	if result == nil {
		return nil
	}

	if client.writer != nil {
		_ = client.writer.Close()
		client.writer = nil
	}

	if result.Err != nil {
		return fmt.Errorf(
			"ConversationReplayClient.checkSendResult: %w: %w",
			ErrSession,
			result.Err,
		)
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
			"ConversationReplayClient.checkSendResult: %w: unexpected status code %v",
			ErrSession,
			result.Response.StatusCode(),
		)
	}

	return nil
}

func (client *ConversationReplayClient) getSessionError() error {
	resp, err := client.httpclient.GetReplaySessionStatusWithResponse(
		client.ctx,
		client.sessionID,
	)
	if err != nil {
		return fmt.Errorf(
			"ConversationReplayClient.getSessionError: %w: %w",
			ErrSession,
			err,
		)
	}

	if resp.JSON404 != nil {
		return convertErrorObject(resp.JSON404)
	}

	if resp.JSON200 != nil {
		return convertErrorObject(resp.JSON200.Error)
	}

	return fmt.Errorf(
		"ConversationReplayClient.getSessionError: %w: unexpected status code %v",
		ErrSession,
		resp.StatusCode(),
	)
}

type sendMessageResult struct {
	Response *replayapi.SendMessageResp
	Err      error
}
