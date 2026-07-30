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

	commonapi "github.com/ivknv/netpb/pkg/api/openapi/common"
	recordapi "github.com/ivknv/netpb/pkg/api/openapi/record/client"
	"github.com/ivknv/netpb/pkg/types"
)

// High-level client for recording invidividual messages within a stream.
// Implements an [io.Writer]-like interface.
type MessageRecorderClient struct {
	ctx            context.Context
	pipeWriter     *io.PipeWriter
	result         atomic.Pointer[recordMessageResult]
	wg             sync.WaitGroup
	httpclient     *recordapi.ClientWithResponses
	sessionID      commonapi.SessionID
	conversationID commonapi.ConversationID
	slot           commonapi.Slot
	sender         types.Sender
	receiver       types.Receiver
}

func (client *MessageRecorderClient) startUpload(ctx context.Context) {
	if client.pipeWriter != nil {
		panic(errors.New("attempt to call MessageRecorderClient.startUpload() while a previous upload did not finish"))
	}

	client.ctx = ctx

	pipeReader, pipeWriter := io.Pipe()

	client.wg.Go(func() {
		defer func() {
			if err := recover(); err != nil {
				client.result.Store(&recordMessageResult{Err: fmt.Errorf("panic: %v\n%s", err, debug.Stack())})
			}
		}()

		defer func() { _ = pipeReader.Close() }()

		resp, err := client.httpclient.RecordMessageWithBodyWithResponse(
			ctx,
			client.sessionID,
			client.conversationID,
			client.slot,
			&recordapi.RecordMessageParams{
				Sender:   commonapi.PeerName(client.sender),
				Receiver: commonapi.PeerName(client.receiver),
			},
			"application/octet-stream",
			pipeReader,
		)
		client.result.Store(&recordMessageResult{Response: resp, Err: err})
	})

	client.pipeWriter = pipeWriter
}

// Write data to the internal buffer. When the buffer size exceeds a certain
// limit or [MessageRecorderClient.Flush] is called, it will be sent to the
// server to be recorded.
//
// On success, returns the number of written bytes.
//
// Possible error codes:
//   - [ErrSessionNotFound] if the session is not active.
//   - [ErrSession] on any other failure.
func (client *MessageRecorderClient) Write(buf []byte) (int, error) {
	if client.pipeWriter == nil {
		client.startUpload(client.ctx)
	}

	n, err := client.pipeWriter.Write(buf)
	if err != nil {
		return n, fmt.Errorf("MessageRecorderClient.Write: %w: %w", ErrSession, err)
	}

	if result := client.result.Load(); result != nil {
		if result.Err != nil {
			return n, fmt.Errorf("MessageRecorderClient.Write: %w: %w", ErrSession, result.Err)
		}

		if result.Response.JSON404 != nil {
			return n, convertErrorObject(result.Response.JSON404)
		}

		if result.Response.JSON409 != nil {
			return n, convertErrorObject(result.Response.JSON409)
		}

		if result.Response.StatusCode() != http.StatusCreated {
			return n, fmt.Errorf(
				"MessageRecorderClient.Write: %w: got unexpected status code %v",
				ErrSession,
				result.Response.StatusCode(),
			)
		}
	}

	return n, nil
}

// End the message. If some data is still buffered, [MessageRecorderClient.Flush] will
// be called first. After that, the underlying stream is closed.
//
// Possible error codes:
//   - [ErrSessionNotFound] if the session is not active.
//   - [ErrSession] on any other failure.
func (client *MessageRecorderClient) Close() error {
	closeErr := client.pipeWriter.Close()
	client.wg.Wait()

	defer client.result.Store(nil)

	if result := client.result.Load(); result != nil {
		if result.Err != nil {
			return fmt.Errorf("MessageRecorderClient.Close: %w: %w", ErrSession, result.Err)
		}

		if result.Response.JSON404 != nil {
			return convertErrorObject(result.Response.JSON404)
		}

		if result.Response.JSON409 != nil {
			return convertErrorObject(result.Response.JSON409)
		}

		if result.Response.StatusCode() != http.StatusCreated {
			return fmt.Errorf(
				"MessageRecorderClient.Close: %w: got unexpected status code %v",
				ErrSession,
				result.Response.StatusCode(),
			)
		}
	}

	return closeErr
}
