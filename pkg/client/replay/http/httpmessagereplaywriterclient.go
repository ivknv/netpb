package http

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"runtime/debug"
	"sync"
	"sync/atomic"
	"time"

	commonapi "github.com/ivknv/netpb/pkg/api/openapi/common"
	replayapi "github.com/ivknv/netpb/pkg/api/openapi/replay/client"
	"github.com/ivknv/netpb/pkg/client"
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

	closed            bool
	sendResult        atomic.Pointer[sendMessageResult]
	endOfStream       bool
	endOfConversation bool

	writer *io.PipeWriter
	wg     sync.WaitGroup
}

func (c *HTTPMessageReplayWriterClient) Write(buf []byte) (int, error) {
	if c.closed {
		return 0, errors.New("attempt to write into a closed writer")
	}

	if err := c.checkSendResult(); err != nil {
		return 0, err
	}

	return c.writer.Write(buf)
}

func (c *HTTPMessageReplayWriterClient) Close() error {
	if c.writer != nil {
		if err := c.writer.Close(); err != nil {
			return err
		}

		c.writer = nil
	}

	c.wg.Wait()
	c.closed = true

	err := c.checkSendResult()
	if err != nil {
		return err
	}

	return nil
}

func (c *HTTPMessageReplayWriterClient) EndOfStream() bool {
	return c.endOfStream
}

func (c *HTTPMessageReplayWriterClient) EndOfConversation() bool {
	return c.endOfConversation
}

func (c *HTTPMessageReplayWriterClient) checkSendResult() error {
	result := c.sendResult.Load()
	if result == nil {
		return nil
	}

	if c.writer != nil {
		_ = c.writer.Close()
		c.writer = nil
	}

	c.sendResult.Store(nil)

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
			&client.UnexpectedStatusError{StatusCode: result.Response.StatusCode()},
		)
	}

	return nil
}

func (c *HTTPMessageReplayWriterClient) start() {
	pipeReader, pipeWriter := io.Pipe()

	c.writer = pipeWriter

	c.wg.Go(func() {
		defer func() {
			if err := recover(); err != nil {
				c.sendResult.Store(&sendMessageResult{
					Err: fmt.Errorf("panic: %v\n%s", err, debug.Stack()),
				})
			}
		}()

		defer func() { _ = pipeReader.Close() }()

		var queryDelayMs *int64
		if c.queryDelay != nil {
			queryDelayMs = new(c.queryDelay.Milliseconds())
		}

		resp, err := c.httpClient.SendMessageWithBodyWithResponse(
			c.ctx,
			commonapi.SessionKey(c.sessionKey),
			replayapi.ConversationReplayID(c.conversationReplayID),
			commonapi.Slot(c.slot),
			&replayapi.SendMessageParams{
				EndOfStream:       new(c.endOfStream),
				EndOfConversation: new(c.endOfConversation),
				QueryDelayMs:      queryDelayMs,
			},
			"application/octet-stream",
			pipeReader,
		)
		c.sendResult.Store(&sendMessageResult{Response: resp, Err: err})
	})
}

type sendMessageResult struct {
	Response *replayapi.SendMessageResp
	Err      error
}
