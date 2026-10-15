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

	commonapi "github.com/ivknv/netpb/pkg/api/openapi/common"
	recordapi "github.com/ivknv/netpb/pkg/api/openapi/record/client"
	"github.com/ivknv/netpb/pkg/client"
	"github.com/ivknv/netpb/pkg/types"
)

// High-level client for recording an individual message within a stream.
// Implements an [io.Writer]-like interface.
type HTTPMessageRecorderClient struct {
	ctx               context.Context
	pipeWriter        *io.PipeWriter
	result            atomic.Pointer[recordMessageResult]
	wg                sync.WaitGroup
	httpClient        *recordapi.ClientWithResponses
	sessionKey        commonapi.SessionKey
	conversationID    commonapi.ConversationID
	slot              commonapi.Slot
	sender            types.Sender
	receiver          types.Receiver
	endOfStream       bool
	endOfConversation bool
}

func (c *HTTPMessageRecorderClient) Write(buf []byte) (int, error) {
	if c.pipeWriter == nil {
		c.startUpload(c.ctx)
	}

	n, err := c.pipeWriter.Write(buf)
	if err != nil {
		return n, fmt.Errorf("MessageRecorderClient.Write: %w", err)
	}

	if result := c.result.Load(); result != nil {
		if result.Err != nil {
			return n, fmt.Errorf("MessageRecorderClient.Write: %w", result.Err)
		}

		if result.Response.JSON400 != nil {
			return n, convertErrorObject(result.Response.JSON400)
		}

		if result.Response.JSON404 != nil {
			return n, convertErrorObject(result.Response.JSON404)
		}

		if result.Response.JSON409 != nil {
			return n, convertErrorObject(result.Response.JSON409)
		}

		if result.Response.StatusCode() != http.StatusCreated {
			return n, fmt.Errorf(
				"MessageRecorderClient.Write: %w",
				&client.UnexpectedStatusError{StatusCode: result.Response.StatusCode()},
			)
		}
	}

	return n, nil
}

func (c *HTTPMessageRecorderClient) Close() error {
	closeErr := c.pipeWriter.Close()
	c.wg.Wait()

	defer c.result.Store(nil)

	if result := c.result.Load(); result != nil {
		if result.Err != nil {
			return fmt.Errorf("MessageRecorderClient.Close: %w", result.Err)
		}

		if result.Response.JSON400 != nil {
			return convertErrorObject(result.Response.JSON400)
		}

		if result.Response.JSON404 != nil {
			return convertErrorObject(result.Response.JSON404)
		}

		if result.Response.JSON409 != nil {
			return convertErrorObject(result.Response.JSON409)
		}

		if result.Response.StatusCode() != http.StatusCreated {
			return fmt.Errorf(
				"MessageRecorderClient.Close: %w",
				&client.UnexpectedStatusError{StatusCode: result.Response.StatusCode()},
			)
		}
	}

	return closeErr
}

func (c *HTTPMessageRecorderClient) startUpload(ctx context.Context) {
	if c.pipeWriter != nil {
		panic(errors.New("attempt to call MessageRecorderClient.startUpload() while a previous upload did not finish"))
	}

	c.ctx = ctx

	pipeReader, pipeWriter := io.Pipe()

	c.wg.Go(func() {
		defer func() {
			if err := recover(); err != nil {
				c.result.Store(&recordMessageResult{Err: fmt.Errorf("panic: %v\n%s", err, debug.Stack())})
			}
		}()

		defer func() { _ = pipeReader.Close() }()

		resp, err := c.httpClient.RecordMessageWithBodyWithResponse(
			ctx,
			c.sessionKey,
			c.conversationID,
			c.slot,
			&recordapi.RecordMessageParams{
				Sender:            commonapi.PeerName(c.sender),
				Receiver:          commonapi.PeerName(c.receiver),
				EndOfStream:       &c.endOfStream,
				EndOfConversation: &c.endOfConversation,
			},
			"application/octet-stream",
			pipeReader,
		)
		c.result.Store(&recordMessageResult{Response: resp, Err: err})
	})

	c.pipeWriter = pipeWriter
}

type recordMessageResult struct {
	Response *recordapi.RecordMessageResp
	Err      error
}
