package record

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

// High-level client for recording an individual message within a stream.
// Implements an [io.Writer]-like interface.
type MessageRecorderClient struct {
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

// Write records the message data.
// On success, returns the number of written bytes.
//
// Possible error codes:
//   - [ErrSessionNotFound] if the recording session is not found.
//   - [ErrConversationNotFound] if the conversation is not found.
//   - [ErrConversationFinalized] if the conversation has already been finalized.
//   - [ErrUnfinishedMessage] if there was a previous unfinished message.
//   - [ErrUnfinishedStreams] if there were other unfinished streams (when
//     [RecordMessageParams.EndOfConversation] is set to true).
func (client *MessageRecorderClient) Write(buf []byte) (int, error) {
	if client.pipeWriter == nil {
		client.startUpload(client.ctx)
	}

	n, err := client.pipeWriter.Write(buf)
	if err != nil {
		return n, fmt.Errorf("MessageRecorderClient.Write: %w", err)
	}

	if result := client.result.Load(); result != nil {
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
				"MessageRecorderClient.Write: %w: got unexpected status code %v",
				ErrUnknown,
				result.Response.StatusCode(),
			)
		}
	}

	return n, nil
}

// Close ends the message. After the remaining data is fully sent, the message
// writer is closed.
//
// Possible error codes:
//   - [ErrSessionNotFound] if the recording session is not found.
//   - [ErrConversationNotFound] if the conversation is not found.
//   - [ErrConversationFinalized] if the conversation has already been finalized.
//   - [ErrUnfinishedMessage] if there was a previous unfinished message.
//   - [ErrUnfinishedStreams] if there were other unfinished streams (when
//     [RecordMessageParams.EndOfConversation] is set to true).
func (client *MessageRecorderClient) Close() error {
	closeErr := client.pipeWriter.Close()
	client.wg.Wait()

	defer client.result.Store(nil)

	if result := client.result.Load(); result != nil {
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
				"MessageRecorderClient.Close: %w: got unexpected status code %v",
				ErrUnknown,
				result.Response.StatusCode(),
			)
		}
	}

	return closeErr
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

		resp, err := client.httpClient.RecordMessageWithBodyWithResponse(
			ctx,
			client.sessionKey,
			client.conversationID,
			client.slot,
			&recordapi.RecordMessageParams{
				Sender:            commonapi.PeerName(client.sender),
				Receiver:          commonapi.PeerName(client.receiver),
				EndOfStream:       &client.endOfStream,
				EndOfConversation: &client.endOfConversation,
			},
			"application/octet-stream",
			pipeReader,
		)
		client.result.Store(&recordMessageResult{Response: resp, Err: err})
	})

	client.pipeWriter = pipeWriter
}

type recordMessageResult struct {
	Response *recordapi.RecordMessageResp
	Err      error
}
