package http

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"time"

	commonapi "github.com/ivknv/netpb/pkg/api/openapi/common"
	replayapi "github.com/ivknv/netpb/pkg/api/openapi/replay/client"
	"github.com/ivknv/netpb/pkg/client"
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

func (c *HTTPMessageReplayReaderClient) Read(buf []byte) (int, error) {
	if c.closed {
		return 0, io.EOF
	}

	n, err := c.recvResult.Body.Read(buf)
	c.position += int64(n)

	switch err {
	case io.EOF:
		_ = c.recvResult.Body.Close()
		c.recvResult = nil
		c.closed = true
	case io.ErrUnexpectedEOF:
		if sessionErr := c.getSessionError(); sessionErr != nil {
			return n, sessionErr
		}
	}

	return n, err
}

func (c *HTTPMessageReplayReaderClient) CheckEOF() error {
	if c.closed {
		return io.EOF
	}

	if c.recvResult != nil {
		resp, err := c.httpClient.GetStreamReaderStatusWithResponse(
			c.ctx,
			commonapi.SessionKey(c.sessionKey),
			replayapi.ConversationReplayID(c.conversationReplayID),
			commonapi.Slot(c.slot),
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
			if resp.JSON200.EndOfMessage && resp.JSON200.Position <= c.position {
				return io.EOF
			}

			return nil
		}

		return fmt.Errorf(
			"MessageReplayReaderClient.CheckEOF: %w",
			&client.UnexpectedStatusError{StatusCode: resp.StatusCode()},
		)
	}

	return nil
}

// EndOfStream returns true if the current/last read message marks end of the
// stream.
func (c *HTTPMessageReplayReaderClient) EndOfStream() bool {
	return c.endOfStream
}

func (c *HTTPMessageReplayReaderClient) EndOfConversation() bool {
	return c.endOfConversation
}

func (c *HTTPMessageReplayReaderClient) Close() error {
	defer func() { c.closed = true }()

	if c.recvResult != nil {
		defer func() {
			_ = c.recvResult.Body.Close()
			c.recvResult = nil
		}()

		// Make sure to wait until the server finishes writing the response.
		// At this point we expect an EOF with no data. Without doing this we
		// may get some nasty race conditions.
		n, err := io.Copy(io.Discard, c.recvResult.Body)
		if err != io.EOF && err != nil {
			return err
		} else if n > 0 {
			return io.ErrUnexpectedEOF
		}
	}

	return nil
}

func (c *HTTPMessageReplayReaderClient) getSessionError() error {
	resp, err := c.httpClient.GetReplaySessionStatusWithResponse(
		c.ctx,
		commonapi.SessionKey(c.sessionKey),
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
		&client.UnexpectedStatusError{StatusCode: resp.StatusCode()},
	)
}

func (c *HTTPMessageReplayReaderClient) start() error {
	var queryDelayMs *int64
	if c.queryDelay != nil {
		queryDelayMs = new(c.queryDelay.Milliseconds())
	}

	resp, err := c.httpClient.ReceiveMessage(
		c.ctx,
		commonapi.SessionKey(c.sessionKey),
		replayapi.ConversationReplayID(c.conversationReplayID),
		commonapi.Slot(c.slot),
		&replayapi.ReceiveMessageParams{QueryDelayMs: queryDelayMs},
	)
	defer func() {
		if resp != nil {
			_ = resp.Body.Close()
		}
	}()

	if err != nil {
		if err == io.ErrUnexpectedEOF {
			if sessionErr := c.getSessionError(); sessionErr != nil {
				return sessionErr
			}

			return err
		}

		return fmt.Errorf("MessageReplayReaderClient.Read: %w", err)
	}

	if resp.StatusCode != http.StatusOK {
		parsed, err := replayapi.ParseReceiveMessageResp(resp)
		if err != nil {
			return fmt.Errorf("MessageReplayReaderClient.Read: %w", err)
		}

		if parsed.JSON400 != nil {
			return convertErrorObject(parsed.JSON400)
		}

		if parsed.JSON404 != nil {
			return convertErrorObject(parsed.JSON404)
		}

		if parsed.JSON409 != nil {
			return convertErrorObject(parsed.JSON409)
		}

		return fmt.Errorf(
			"MessageReplayReaderClient.Read: %w",
			&client.UnexpectedStatusError{StatusCode: resp.StatusCode},
		)
	}

	c.recvResult = resp
	c.endOfStream = resp.Header.Get("X-End-Of-Stream") == "true"
	c.endOfConversation = resp.Header.Get("X-End-Of-Conversation") == "true"
	resp = nil

	return nil
}
