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
	"github.com/ivknv/netpb/pkg/types"
)

// High-level client for running stream replays. Data can be sent or
// received using this client.
//
// If any error occurs throughout the stream, it should be considered
// failed and must be abandoned. [StreamReplayClient.Close] should be
// called after the client is no longer needed.
type StreamReplayClient struct {
	ctx            context.Context
	httpclient     *replayapi.ClientWithResponses
	sessionID      types.ReplaySessionID
	streamReplayID types.StreamReplayID
	requireMatch   bool

	agentRole  types.AgentRole
	serverRole types.ServerRole

	sendResult atomic.Pointer[sendMessageResult]
	recvResult *http.Response

	writer *io.PipeWriter

	wg sync.WaitGroup

	started bool
}

// Information about the stream's message
type MessageInfo struct {
	// Message's direction
	Direction string

	// Message length
	Length int64
}

// Queries information about the stream replay's current message
// Possible error codes:
//   - [ErrSessionNotFound] no active session was found.
//   - [ErrSession] on any other failure.
func (client *StreamReplayClient) GetMessageInfo() (*MessageInfo, error) {
	resp, err := client.httpclient.GetMessageInfoWithResponse(
		client.ctx,
		int64(client.sessionID),
		int64(client.streamReplayID),
	)
	if err != nil {
		return nil, fmt.Errorf(
			"StreamReplayClient.GetMessageInfo: %w: %w",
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
		return &MessageInfo{
			Direction: string(resp.JSON200.Direction),
			Length:    resp.JSON200.Length,
		}, nil
	}

	return nil, fmt.Errorf(
		"StreamReplayClient.GetMessageInfo: %w: unexpected status code %v",
		ErrSession,
		resp.StatusCode(),
	)
}

// Start stream replay without a known initial message direction. This picks
// the next stream replay based entirely on order and provided roles.
// Possible error codes:
//   - [ErrMismatch] no matching flow was found.
//   - [ErrSession] on any other failure.
func (client *StreamReplayClient) StartWithoutKnownDirection() error {
	if !client.started {
		if err := client.startStream(replayapi.Any); err != nil {
			return err
		}
	}

	return nil
}

// Write data into an internal buffer and send it to the replay server.
//
// Possible error codes:
//   - [ErrMismatch] sent chunks did not match the server's expectation.
//   - other session-wide errors.
//   - [ErrSession] on any other failure.
func (client *StreamReplayClient) Write(buf []byte) (int, error) {
	if !client.started {
		if err := client.startStream(replayapi.Send); err != nil {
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
				int64(client.sessionID),
				int64(client.streamReplayID),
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
func (client *StreamReplayClient) FinalizeWrite() error {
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
func (client *StreamReplayClient) Read(buf []byte) (int, error) {
	if !client.started {
		if err := client.startStream(replayapi.Receive); err != nil {
			return 0, err
		}

		if client.streamReplayID == 0 {
			return 0, io.EOF
		}
	}

	if client.recvResult == nil {
		resp, err := client.httpclient.ReceiveMessage(
			client.ctx,
			int64(client.sessionID),
			int64(client.streamReplayID),
		)
		if err != nil {
			if err == io.ErrUnexpectedEOF {
				if sessionErr := client.getSessionError(); sessionErr != nil {
					return 0, sessionErr
				}

				return 0, err
			}

			return 0, fmt.Errorf("StreamReplayClient.Read: %w: %w", ErrSession, err)
		}

		if resp.StatusCode == http.StatusNoContent {
			_ = resp.Body.Close()
			return 0, io.EOF
		}

		if resp.StatusCode != http.StatusOK {
			parsed, err := replayapi.ParseReceiveMessageResp(resp)
			if err != nil {
				return 0, fmt.Errorf("StreamReplayClient.Read: %w: %w", ErrSession, err)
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
				"StreamReplayClient.Read: %w: unexpected status code %v",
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

// FinalizeRead closes the current incoming message's request body. This method
// can be used to cleanly wait for the server to finish handling the request
// after fully reading the message.
//
// If the message data was not fully read, returns [io.ErrUnexpectedEOF].
func (client *StreamReplayClient) FinalizeRead() error {
	if client.recvResult != nil {
		defer func() {
			_ = client.recvResult.Body.Close()
			client.recvResult = nil
		}()

		// Make sure to wait until the server finishes writing the response.
		// At this point we expect an EOF with no data. Without doing this we
		// may get some nasty race conditions.
		n, err := io.Copy(io.Discard, client.recvResult.Body)
		if err != io.EOF && err != nil {
			return err
		} else if n > 0 {
			return io.ErrUnexpectedEOF
		}
	}

	return nil
}

// Close the stream. If the call fails, [ErrSession] is returned.
func (client *StreamReplayClient) Close() error {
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
		return fmt.Errorf("StreamReplayClient.Close: %w: %w", ErrSession, firstErr)
	}

	return nil
}

// Set a flag that allows incoming message match failures to not be considered
// errors. If set, [StreamReplayClient.Read] will return [io.EOF] instead
// of [ErrMismatch] (unless there is a session-wide error, of course).
func (client *StreamReplayClient) DoNotRequireMatch() {
	client.requireMatch = false
}

func (client *StreamReplayClient) startStream(direction replayapi.MessageDirection) error {
	requireMatch := client.requireMatch
	if direction != replayapi.Receive {
		requireMatch = true
	}

	resp, err := client.httpclient.ReplayStreamWithResponse(
		client.ctx,
		int64(client.sessionID),
		&replayapi.ReplayStreamParams{
			AgentRole:        string(client.agentRole),
			ServerRole:       string(client.serverRole),
			InitialDirection: direction,
			RequireMatch:     &requireMatch,
		},
	)
	if err != nil {
		return fmt.Errorf("StreamReplayClient.startStream: %w: %w", ErrSession, err)
	}

	if resp.JSON404 != nil {
		return convertErrorObject(resp.JSON404)
	}

	if resp.JSON409 != nil {
		return convertErrorObject(resp.JSON409)
	}

	if resp.JSON201 != nil {
		client.streamReplayID = types.StreamReplayID(resp.JSON201.StreamReplayId)
		client.started = true
		return nil
	}

	if resp.StatusCode() == http.StatusNoContent {
		client.started = true
		return nil
	}

	return fmt.Errorf(
		"StreamReplayClient.startStream: %w: unexpected status code %v",
		ErrSession,
		resp.StatusCode(),
	)
}

func (client *StreamReplayClient) checkSendResult() error {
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
			"StreamReplayClient.checkSendResult: %w: %w",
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
			"StreamReplayClient.checkSendResult: %w: unexpected status code %v",
			ErrSession,
			result.Response.StatusCode(),
		)
	}

	return nil
}

func (client *StreamReplayClient) getSessionError() error {
	resp, err := client.httpclient.GetReplaySessionStatusWithResponse(
		client.ctx,
		int64(client.sessionID),
	)
	if err != nil {
		return fmt.Errorf(
			"StreamReplayClient.getSessionError: %w: %w",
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
		"StreamReplayClient.getSessionError: %w: unexpected status code %v",
		ErrSession,
		resp.StatusCode(),
	)
}

type sendMessageResult struct {
	Response *replayapi.SendMessageResp
	Err      error
}
