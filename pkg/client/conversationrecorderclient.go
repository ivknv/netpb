package client

import (
	"context"
	"fmt"
	"net/http"

	recordapi "github.com/ivknv/netpb/pkg/api/openapi/record/client"
)

// High-level client keeps track of the conversation state during a record
// session.
type ConversationRecorderClient struct {
	httpclient     *recordapi.ClientWithResponses
	sessionID      int64
	conversationID int64
}

// Begin recording a new flow within the current conversation. ctx is the
// context that will be passed to gRPC method calls. Sender is the peer that is
// sending the data. Receiver is the peer that receives the data from the
// sender peer.
//
// Returns a [FlowRecorderClient] instance.
func (client *ConversationRecorderClient) StartNewFlow(
	ctx context.Context,
	sender string,
	receiver string,
	info map[string]any,
) (*FlowRecorderClient, error) {
	params := recordapi.StartFlowParams{Sender: sender, Receiver: receiver}

	resp, err := client.httpclient.StartFlowWithResponse(
		ctx,
		client.sessionID,
		client.conversationID,
		&params,
		recordapi.StartFlowJSONRequestBody(info),
	)

	if err != nil {
		return nil, fmt.Errorf("ConversationRecorderClient.StartNewFlow: %w: %w", ErrSession, err)
	}

	if resp.JSON404 != nil {
		return nil, convertErrorObject(resp.JSON404)
	}

	if resp.JSON409 != nil {
		return nil, convertErrorObject(resp.JSON409)
	}

	var flowID int64
	if resp.JSON201 != nil {
		flowID = resp.JSON201.FlowId
	} else {
		return nil, fmt.Errorf(
			"ConversationRecorderClient.StartNewFlow: %w: got unexpected status code %v",
			ErrSession,
			resp.StatusCode(),
		)
	}

	flowRecorderClient := FlowRecorderClient{
		httpclient:     client.httpclient,
		sessionID:      client.sessionID,
		conversationID: client.conversationID,
		flowID:         flowID,
	}

	flowRecorderClient.startUpload(ctx)

	return &flowRecorderClient, nil
}

// End the conversation. This method must be called after the final flow in the
// conversation has been sent.
//
// Possible error codes:
//   - [ErrSessionNotFound] if the session is not active.
//   - [ErrSession] on any other failure.
func (client *ConversationRecorderClient) Finalize(ctx context.Context) error {
	resp, err := client.httpclient.FinalizeConversationWithResponse(ctx, client.sessionID, client.conversationID)
	if err != nil {
		return fmt.Errorf("ConversationRecorderClient.Finalize: %w: %w", ErrSession, err)
	}

	if resp.JSON404 != nil {
		return convertErrorObject(resp.JSON404)
	}

	if resp.JSON409 != nil {
		return convertErrorObject(resp.JSON409)
	}

	if resp.StatusCode() != http.StatusNoContent {
		return fmt.Errorf(
			"ConversationRecorderClient.Finalize: %w: got unexpected status code %v",
			ErrSession,
			resp.StatusCode(),
		)
	}

	return nil
}

type flowPutResult struct {
	Response *recordapi.PutFlowResp
	Err      error
}
