package client

import (
	"context"
	"fmt"
	"net/http"

	commonapi "github.com/ivknv/netpb/pkg/api/openapi/common"
	recordapi "github.com/ivknv/netpb/pkg/api/openapi/record/client"
	"github.com/ivknv/netpb/pkg/types"
)

type ConversationRecorderClient struct {
	httpClient     *recordapi.ClientWithResponses
	sessionID      commonapi.SessionID
	conversationID commonapi.ConversationID
}

// Begin recording a new stream. ctx is the context that will be passed
// to HTTP requests.
//
// On success, returns a [StreamRecorderClient] instance.
//
// Possible error codes:
//   - [ErrSessionNotFound] if the session is not active.
//   - [ErrSession] on any other failure.
func (client *ConversationRecorderClient) StartNewStream(ctx context.Context, slot types.Slot) (*StreamRecorderClient, error) {
	resp, err := client.httpClient.StartStreamWithResponse(
		ctx,
		client.sessionID,
		client.conversationID,
		commonapi.Slot(slot),
	)
	if err != nil {
		return nil, fmt.Errorf("ConversationRecorderClient.StartNewStream: %w: %w", ErrSession, err)
	}

	if resp.StatusCode() == http.StatusCreated {
		return &StreamRecorderClient{
			httpClient:     client.httpClient,
			sessionID:      client.sessionID,
			conversationID: client.conversationID,
			slot:           commonapi.Slot(slot),
		}, nil
	}

	if resp.JSON404 != nil {
		return nil, convertErrorObject(resp.JSON404)
	}

	if resp.JSON409 != nil {
		return nil, convertErrorObject(resp.JSON409)
	}

	return nil, fmt.Errorf(
		"ConversationRecorderClient.StartNewStream: %w: got unexpected status code %v",
		ErrSession,
		resp.StatusCode(),
	)
}

func (client *ConversationRecorderClient) Finalize(ctx context.Context) error {
	resp, err := client.httpClient.FinalizeConversationWithResponse(
		ctx,
		commonapi.SessionID(client.sessionID),
		commonapi.ConversationID(client.conversationID),
	)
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
