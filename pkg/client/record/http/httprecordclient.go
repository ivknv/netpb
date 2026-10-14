package http

import (
	"context"
	"fmt"
	"net/http"

	commonapi "github.com/ivknv/netpb/pkg/api/openapi/common"
	recordapi "github.com/ivknv/netpb/pkg/api/openapi/record/client"
	"github.com/ivknv/netpb/pkg/client/record"
	"github.com/ivknv/netpb/pkg/types"
)

var _ record.RecordClient = (*HTTPRecordClient)(nil)

// HTTPRecordClient is a high-level client for recording playbooks. It internally
// uses the HTTP API. Each record session has its own [HTTPRecordClient]
// instance.
type HTTPRecordClient struct {
	baseURL    string
	httpClient *recordapi.ClientWithResponses
}

// NewHTTPRecordClient creates a new [HTTPRecordClient] instance using the provided
// HTTP client and base URL.
func NewHTTPRecordClient(baseURL string, httpClient *http.Client) *HTTPRecordClient {
	client, err := recordapi.NewClientWithResponses(baseURL, func(c *recordapi.Client) error {
		c.Client = httpClient
		return nil
	})
	if err != nil {
		// Should never happen in practice
		panic(err)
	}

	return &HTTPRecordClient{baseURL: baseURL, httpClient: client}
}

func (client *HTTPRecordClient) StartSession(
	ctx context.Context,
	sessionKey types.RecordSessionKey,
	config record.RecordSessionConfig,
) error {
	chunkSize := int64(config.ChunkSize)

	resp, err := client.httpClient.StartRecordSessionWithResponse(
		ctx,
		commonapi.SessionKey(sessionKey),
		&recordapi.StartRecordSessionParams{
			PlaybookName: config.PlaybookName,
			ChunkSize:    &chunkSize,
		},
	)

	if err != nil {
		return fmt.Errorf("RecordClient.StartSession: %w", err)
	}

	if resp.StatusCode() == http.StatusCreated {
		return nil
	} else if resp.JSON400 != nil {
		return convertErrorObject(resp.JSON400)
	} else if resp.JSON409 != nil {
		return convertErrorObject(resp.JSON409)
	} else {
		return fmt.Errorf(
			"StartRecordSession: %w",
			&record.UnexpectedStatusError{StatusCode: resp.StatusCode()},
		)
	}
}

func (client *HTTPRecordClient) SavePlaybook(ctx context.Context, sessionKey types.RecordSessionKey) error {
	resp, err := client.httpClient.SavePlaybookWithResponse(ctx, commonapi.SessionKey(sessionKey))
	if err != nil {
		return fmt.Errorf("RecordClient.Save: %w", err)
	}

	if resp.JSON404 != nil {
		return convertErrorObject(resp.JSON404)
	}

	if resp.JSON409 != nil {
		return convertErrorObject(resp.JSON409)
	}

	if resp.StatusCode() != http.StatusNoContent {
		return fmt.Errorf(
			"RecordClient.Save: %w",
			&record.UnexpectedStatusError{StatusCode: resp.StatusCode()},
		)
	}

	return nil
}

func (client *HTTPRecordClient) CancelSession(ctx context.Context, sessionKey types.RecordSessionKey) error {
	resp, err := client.httpClient.DeleteRecordSessionWithResponse(ctx, commonapi.SessionKey(sessionKey))
	if err != nil {
		return fmt.Errorf("RecordClient.Cancel: %w", err)
	}

	if resp.JSON404 != nil {
		return convertErrorObject(resp.JSON404)
	}

	if resp.StatusCode() != http.StatusNoContent {
		return fmt.Errorf(
			"RecordClient.Cancel %w",
			&record.UnexpectedStatusError{StatusCode: resp.StatusCode()},
		)
	}

	return nil
}

func (client *HTTPRecordClient) StartNewConversation(ctx context.Context, sessionKey types.RecordSessionKey) (types.ConversationID, error) {
	resp, err := client.httpClient.StartConversationWithResponse(ctx, commonapi.SessionKey(sessionKey))
	if err != nil {
		return 0, fmt.Errorf("RecordClient.NewConversation: %w", err)
	}

	if resp.JSON201 != nil {
		return types.ConversationID(resp.JSON201.ConversationId), nil
	}

	if resp.JSON404 != nil {
		return 0, convertErrorObject(resp.JSON404)
	}

	if resp.JSON409 != nil {
		return 0, convertErrorObject(resp.JSON409)
	}

	return 0, fmt.Errorf(
		"RecordClient.StartNewConversation: %w",
		&record.UnexpectedStatusError{StatusCode: resp.StatusCode()},
	)
}

func (client *HTTPRecordClient) DiscardConversation(
	ctx context.Context,
	sessionKey types.RecordSessionKey,
	conversationID types.ConversationID,
) error {
	resp, err := client.httpClient.DiscardRecordedConversationWithResponse(
		ctx,
		commonapi.SessionKey(sessionKey),
		commonapi.ConversationID(conversationID),
	)
	if err != nil {
		return fmt.Errorf("RecordClient.DiscardConversation: %w", err)
	}

	if resp.StatusCode() == http.StatusNoContent {
		return nil
	}

	if resp.JSON400 != nil {
		return convertErrorObject(resp.JSON400)
	}

	if resp.JSON404 != nil {
		return convertErrorObject(resp.JSON404)
	}

	if resp.JSON409 != nil {
		return convertErrorObject(resp.JSON409)
	}

	return fmt.Errorf(
		"RecordClient.DiscardConversation: %w",
		&record.UnexpectedStatusError{StatusCode: resp.StatusCode()},
	)
}

func (client *HTTPRecordClient) RecordMessage(
	ctx context.Context,
	sessionKey types.RecordSessionKey,
	conversationID types.ConversationID,
	slot types.Slot,
	params record.RecordMessageParams,
) record.MessageRecorderClient {
	msgRecorderClient := HTTPMessageRecorderClient{
		httpClient:        client.httpClient,
		sender:            params.Sender,
		receiver:          params.Receiver,
		sessionKey:         commonapi.SessionKey(sessionKey),
		conversationID:    commonapi.ConversationID(conversationID),
		slot:              commonapi.Slot(slot),
		endOfStream:       params.EndOfStream,
		endOfConversation: params.EndOfConversation,
	}

	msgRecorderClient.startUpload(ctx)

	return &msgRecorderClient
}
