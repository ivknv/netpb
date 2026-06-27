package client

import (
	"fmt"
	"io"
	"net/http"
	"sync"
	"sync/atomic"
)

// High-level client for recording invidividual flows within a conversation.
// Implements an [io.Writer]-like interface.
type FlowRecorderClient struct {
	pipeWriter *io.PipeWriter
	result atomic.Pointer[flowRecordResult]
	wg sync.WaitGroup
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
	n, err := client.pipeWriter.Write(buf)
	if err != nil {
		return n, fmt.Errorf("FlowRecorderClient.Write: %w: %w", ErrSession, err)
	}

	if result := client.result.Load(); result != nil {
		if result.Err != nil {
			return n, fmt.Errorf("FlowRecorderClient.Write: %w: %w", ErrSession, result.Err)
		}

		if result.Response.JSON404 != nil {
			return n, fmt.Errorf("%w: %v", ErrSessionNotFound, result.Response.JSON404.Message)
		}

		if result.Response.StatusCode() != http.StatusNoContent {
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

	if result := client.result.Load(); result != nil {
		if result.Err != nil {
			return fmt.Errorf("FlowRecorderClient.Close: %w: %w", ErrSession, result.Err)
		}

		if result.Response.JSON404 != nil {
			return fmt.Errorf("%w: %v", ErrSessionNotFound, result.Response.JSON404.Message)
		}

		if result.Response.StatusCode() != http.StatusNoContent {
			return fmt.Errorf(
				"FlowRecorderClient.Close: %w: got unexpected status code %v",
				ErrSession,
				result.Response.StatusCode(),
			)
		}
	}

	return closeErr
}
