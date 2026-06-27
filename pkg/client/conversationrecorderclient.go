package client

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"runtime/debug"

	recordapi "github.com/ivknv/netpb/pkg/api/openapi/record/client"
)

// High-level client keeps track of the conversation state during a record
// session.
type ConversationRecorderClient struct {
	httpclient *recordapi.ClientWithResponses
	sessionID int64
	conversationID int64
	conversationStarted bool
}

// Begin recording a new flow within the current conversation. ctx is the
// context that will be passed to gRPC method calls. Sender is the peer that is
// sending the data. Receiver is the peer that receives the data from the
// sender peer.
//
// Returns a [FlowRecorderClient] instance.
func (client *ConversationRecorderClient) RecordFlow(
	ctx context.Context,
	sender string,
	receiver string,
) *FlowRecorderClient {
	pipeReader, pipeWriter := io.Pipe()

	startOfConversation := !client.conversationStarted

	params := recordapi.RecordFlowParams{
		Sender: sender,
		Receiver: receiver,
		StartOfConversation: &startOfConversation,
	}

	flowRecorderClient := FlowRecorderClient{pipeWriter: pipeWriter}

	flowRecorderClient.wg.Go(func() {
		defer func() {
			if err := recover(); err != nil {
				flowRecorderClient.result.Store(&flowRecordResult{Err: fmt.Errorf("panic: %v\n%s", err, debug.Stack())})
			}
		}()

		defer func() { _ = pipeReader.Close() }()

		resp, err := client.httpclient.RecordFlowWithBodyWithResponse(
			ctx,
			client.sessionID,
			client.conversationID,
			&params,
			"application/octet-stream",
			pipeReader,
		)
		flowRecorderClient.result.Store(&flowRecordResult{Response: resp, Err: err})
	})

	client.conversationStarted = true

	return &flowRecorderClient
}

// End the conversation. This method must be called after the final flow in the
// conversation has been sent.
//
// Possible error codes:
//   - [ErrSessionNotFound] if the session is not active.
//   - [ErrSession] on any other failure.
func (client *ConversationRecorderClient) End(ctx context.Context) error {
	resp, err := client.httpclient.EndConversationWithResponse(ctx, client.sessionID, client.conversationID)
	if err != nil {
		return fmt.Errorf("ConversationRecorderClient.End: %w: %w", ErrSession, err)
	}

	if resp.JSON404 != nil {
		return fmt.Errorf("%w: %v", ErrSessionNotFound, resp.JSON404.Message)
	}

	if resp.StatusCode() != http.StatusNoContent {
		return fmt.Errorf(
			"ConversationRecorderClient.End: %w: got unexpected status code %v",
			ErrSession,
			resp.StatusCode(),
		)
	}

	return nil
}

type flowRecordResult struct {
	Response *recordapi.RecordFlowResp
	Err error
}
