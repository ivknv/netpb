package http

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"time"

	commonapi "github.com/ivknv/netpb/pkg/api/openapi/common"
	replayapi "github.com/ivknv/netpb/pkg/api/openapi/replay/client"
	"github.com/ivknv/netpb/pkg/client/replay"
	"github.com/ivknv/netpb/pkg/types"
)

// HTTPMessageReplayReaderClient implements [io.ReadCloser] interface for reading
// message replay.
type HTTPMessageReplayReaderClient struct {
	ctx                  context.Context
	httpClient           *replayapi.ClientWithResponses
	sessionKey           types.ReplaySessionKey
	conversationReplayID types.ConversationReplayID
	slot                 types.Slot
	queryDelay           *time.Duration

	recvResult        *http.Response
	closed            bool
	endOfStream       bool
	endOfConversation bool
	position          int64
}

// Read receives data from the server. Server response is buffered, any time the
// buffer is consumed by this method, new response is queried to populate the
// buffer.
//
// Possible errors:
//   - [io.EOF] when there's nothing to receive.
//   - [ErrChunkMismatch] if the there was no message to read (unexpected receive).
//   - [ErrReplayStalled] if the replay session stalls while waiting for the next chunk.
//   - [ErrSessionNotFound] if the replay session is not found.
//   - [ErrConversationNotFound] if the conversation replay is not found.
func (client *HTTPMessageReplayReaderClient) Read(buf []byte) (int, error) {
	if client.closed {
		return 0, io.EOF
	}

	if client.recvResult == nil {
		var queryDelayMs *int64
		if client.queryDelay != nil {
			queryDelayMs = new(client.queryDelay.Milliseconds())
		}

		resp, err := client.httpClient.ReceiveMessage(
			client.ctx,
			commonapi.SessionKey(client.sessionKey),
			replayapi.ConversationReplayID(client.conversationReplayID),
			commonapi.Slot(client.slot),
			&replayapi.ReceiveMessageParams{QueryDelayMs: queryDelayMs},
		)
		if err != nil {
			if err == io.ErrUnexpectedEOF {
				if sessionErr := client.getSessionError(); sessionErr != nil {
					return 0, sessionErr
				}

				return 0, err
			}

			return 0, fmt.Errorf("MessageReplayReaderClient.Read: %w", err)
		}

		if resp.StatusCode != http.StatusOK {
			parsed, err := replayapi.ParseReceiveMessageResp(resp)
			if err != nil {
				return 0, fmt.Errorf("MessageReplayReaderClient.Read: %w", err)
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
				"MessageReplayReaderClient.Read: %w",
				&replay.UnexpectedStatusError{StatusCode: resp.StatusCode},
			)
		}

		client.recvResult = resp
		client.endOfStream = resp.Header.Get("X-End-Of-Stream") == "true"
		client.endOfConversation = resp.Header.Get("X-End-Of-Conversation") == "true"
	}

	n, err := client.recvResult.Body.Read(buf)
	client.position += int64(n)

	switch err {
	case io.EOF:
		_ = client.recvResult.Body.Close()
		client.recvResult = nil
		client.closed = true
	case io.ErrUnexpectedEOF:
		if sessionErr := client.getSessionError(); sessionErr != nil {
			return n, sessionErr
		}
	}

	return n, err
}

// CheckEOF safely checks if the client has fully read the message without
// consuming the data or otherwise affecting the replay in any way.
//
// This method is intended primarily for testing purposes, it should not be
// needed for normal uses.
//
// Note that there is no practical reason to call this method after
// [HTTPMessageReplayReaderClient.Read] has already returned [io.EOF] or the stream replay
// has been closed.
//
// If the current message has been fully read, returns [io.EOF]. Otherwise,
// returns nil.
//
// Possible errors:
//   - [io.EOF] if the current message has been fully read.
//   - [ErrSessionNotFound] if the replay session is not found.
//   - [ErrConversationNotFound] if the conversation does not exist.
//   - [ErrStreamNotFound] if the stream does not exist.
func (client *HTTPMessageReplayReaderClient) CheckEOF() error {
	if client.closed {
		return io.EOF
	}

	if client.recvResult != nil {
		resp, err := client.httpClient.GetStreamReaderStatusWithResponse(
			client.ctx,
			commonapi.SessionKey(client.sessionKey),
			replayapi.ConversationReplayID(client.conversationReplayID),
			commonapi.Slot(client.slot),
		)
		if err != nil {
			return fmt.Errorf("MessageReplayReaderClient.CheckEOF: %w", err)
		}

		if resp.JSON404 != nil {
			return convertErrorObject(resp.JSON404)
		}

		if resp.JSON400 != nil {
			return convertErrorObject(resp.JSON400)
		}

		if resp.JSON200 != nil {
			if resp.JSON200.EndOfMessage && resp.JSON200.Position <= client.position {
				return io.EOF
			}

			return nil
		}

		return fmt.Errorf(
			"MessageReplayReaderClient.CheckEOF: %w",
			&replay.UnexpectedStatusError{StatusCode: resp.StatusCode()},
		)
	}

	return nil
}

// EndOfStream returns true if the current/last read message marks end of the
// stream.
func (client *HTTPMessageReplayReaderClient) EndOfStream() bool {
	return client.endOfStream
}

// EndOfConversation returns true if the current/last read message marks end of
// the conversation.
func (client *HTTPMessageReplayReaderClient) EndOfConversation() bool {
	return client.endOfConversation
}

// Close closes the current incoming message's request body. This method
// must be used to cleanly wait for the server to finish handling the request
// after fully reading the message.
//
// If the message data was not fully read, returns [io.ErrUnexpectedEOF].
func (client *HTTPMessageReplayReaderClient) Close() error {
	defer func() { client.closed = true }()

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

func (client *HTTPMessageReplayReaderClient) getSessionError() error {
	resp, err := client.httpClient.GetReplaySessionStatusWithResponse(
		client.ctx,
		commonapi.SessionKey(client.sessionKey),
	)
	if err != nil {
		return fmt.Errorf("MessageReplayReaderClient.getSessionError: %w", err)
	}

	if resp.JSON404 != nil {
		return convertErrorObject(resp.JSON404)
	}

	if resp.JSON200 != nil {
		return convertErrorObject(resp.JSON200.Error)
	}

	return fmt.Errorf(
		"MessageReplayReaderClient.getSessionError: %w",
		&replay.UnexpectedStatusError{StatusCode: resp.StatusCode()},
	)
}
