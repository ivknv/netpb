package client

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"runtime/debug"
	"sync"
	"sync/atomic"

	recordapi "github.com/ivknv/netpb/pkg/api/openapi/record/client"
)

// High-level client for recording invidividual flows within a conversation.
// Implements an [io.Writer]-like interface.
type FlowRecorderClient struct {
	ctx            context.Context
	pipeWriter     *io.PipeWriter
	result         atomic.Pointer[flowPutResult]
	wg             sync.WaitGroup
	httpclient     *recordapi.ClientWithResponses
	sessionID      int64
	conversationID int64
	flowID         int64
}

func (client *FlowRecorderClient) startUpload(ctx context.Context) {
	if client.pipeWriter != nil {
		panic(errors.New("attempt to call FlowRecorderClient.startUpload() while a previous upload did not finish"))
	}

	client.ctx = ctx

	pipeReader, pipeWriter := io.Pipe()

	client.wg.Go(func() {
		defer func() {
			if err := recover(); err != nil {
				client.result.Store(&flowPutResult{Err: fmt.Errorf("panic: %v\n%s", err, debug.Stack())})
			}
		}()

		defer func() { _ = pipeReader.Close() }()

		resp, err := client.httpclient.PutFlowWithBodyWithResponse(
			ctx,
			client.sessionID,
			client.conversationID,
			client.flowID,
			"application/octet-stream",
			pipeReader,
		)
		client.result.Store(&flowPutResult{Response: resp, Err: err})
	})

	client.pipeWriter = pipeWriter
}

// Write data to the internal buffer. When the buffer size exceeds a certain
// limit or [FlowRecorderClient.Flush] is called, it will be sent to the
// server to be recorded.
//
// On success, returns the number of written bytes.
//
// Possible error codes:
//   - [ErrSessionNotFound] if the session is not active.
//   - [ErrSession] on any other failure.
func (client *FlowRecorderClient) Write(buf []byte) (int, error) {
	if client.pipeWriter == nil {
		client.startUpload(client.ctx)
	}

	n, err := client.pipeWriter.Write(buf)
	if err != nil {
		return n, fmt.Errorf("FlowRecorderClient.Write: %w: %w", ErrSession, err)
	}

	if result := client.result.Load(); result != nil {
		if result.Err != nil {
			return n, fmt.Errorf("FlowRecorderClient.Write: %w: %w", ErrSession, result.Err)
		}

		if result.Response.JSON404 != nil {
			return n, convertErrorObject(result.Response.JSON404)
		}

		if result.Response.JSON409 != nil {
			return n, convertErrorObject(result.Response.JSON409)
		}

		if result.Response.StatusCode() != http.StatusNoContent && result.Response.StatusCode() != http.StatusCreated {
			return n, fmt.Errorf(
				"FlowRecorderClient.Write: %w: got unexpected status code %v",
				ErrSession,
				result.Response.StatusCode(),
			)
		}
	}

	return n, nil
}

// End the flow. If some data is still buffered, [FlowRecorderClient.Flush] will
// be called first. After that, the underlying stream is closed.
//
// Possible error codes:
//   - [ErrSessionNotFound] if the session is not active.
//   - [ErrSession] on any other failure.
func (client *FlowRecorderClient) Close() error {
	closeErr := client.pipeWriter.Close()
	client.wg.Wait()

	defer client.result.Store(nil)

	if result := client.result.Load(); result != nil {
		if result.Err != nil {
			return fmt.Errorf("FlowRecorderClient.Close: %w: %w", ErrSession, result.Err)
		}

		if result.Response.JSON404 != nil {
			return convertErrorObject(result.Response.JSON404)
		}

		if result.Response.JSON409 != nil {
			return convertErrorObject(result.Response.JSON409)
		}

		if result.Response.StatusCode() != http.StatusNoContent && result.Response.StatusCode() != http.StatusCreated {
			return fmt.Errorf(
				"FlowRecorderClient.Close: %w: got unexpected status code %v",
				ErrSession,
				result.Response.StatusCode(),
			)
		}
	}

	return closeErr
}

// Discard the previously written flow and start over. After that, the flow can
// be recorded again from scratch, [FlowRecorderClient.Write] can be called for
// that.
//
// Possible error codes:
//   - [ErrSessionNotFound] if the session is not active.
//   - [ErrSession] on any other failure.
func (client *FlowRecorderClient) Restart(ctx context.Context) error {
	if err := client.Close(); err != nil {
		return err
	}

	client.pipeWriter = nil
	client.startUpload(ctx)

	return nil
}
