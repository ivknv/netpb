package client

import (
	"context"
	"fmt"
	"net/http"

	commonapi "github.com/ivknv/netpb/pkg/api/openapi/common"
	recordapi "github.com/ivknv/netpb/pkg/api/openapi/record/client"
	"github.com/ivknv/netpb/pkg/types"
)

// High-level client for recording playbooks. It internally uses the HTTP API.
// Each record session has its own [RecordClient] instance.
type RecordClient struct {
	baseURL    string
	httpClient *recordapi.ClientWithResponses
}

// Configuration for [RecordClient.StartSession]
type RecordSessionConfig struct {
	// Output database filename
	PlaybookName string

	// Chunk size that will be used during recording. All recorded data will be
	// broken down into chunks of this size (in bytes).
	ChunkSize int
}

// Creates a new [RecordClient] instance using the provided HTTP client and
// base URL.
func NewRecordClient(baseURL string, httpClient *http.Client) *RecordClient {
	client, err := recordapi.NewClientWithResponses(baseURL, func(c *recordapi.Client) error {
		c.Client = httpClient
		return nil
	})
	if err != nil {
		// Should never happen in practice
		panic(err)
	}

	return &RecordClient{baseURL: baseURL, httpClient: client}
}

// Starts a new record session using the provided config and context for sending
// an HTTP request.
//
// On success, returns ID of the started record session. On failure, returns [ErrSession].
func (client *RecordClient) StartSession(ctx context.Context, config RecordSessionConfig) (types.RecordSessionID, error) {
	chunkSize := int64(config.ChunkSize)

	resp, err := client.httpClient.StartRecordSessionWithResponse(ctx, &recordapi.StartRecordSessionParams{
		PlaybookName: config.PlaybookName,
		ChunkSize:    &chunkSize,
	})

	if err != nil {
		return 0, fmt.Errorf("RecordClient.StartSession: %w: %w", ErrSession, err)
	}

	if resp.JSON201 != nil {
		return types.RecordSessionID(resp.JSON201.SessionId), nil
	} else {
		return 0, fmt.Errorf(
			"StartRecordSession: %w: got unexpected status code %v",
			ErrSession,
			resp.StatusCode(),
		)
	}
}

// Ends and saves the recorded session. ctx is the context that will be passed
// to HTTP requests.
//
// Possible error codes:
//   - [ErrSessionNotFound] if the session is not active.
//   - [ErrSession] on any other failure.
func (client *RecordClient) SavePlaybook(ctx context.Context, sessionID types.RecordSessionID) error {
	resp, err := client.httpClient.SavePlaybookWithResponse(ctx, commonapi.SessionID(sessionID))
	if err != nil {
		return fmt.Errorf("RecordClient.Save: %w: %w", ErrSession, err)
	}

	if resp.JSON404 != nil {
		return convertErrorObject(resp.JSON404)
	}

	if resp.JSON409 != nil {
		return convertErrorObject(resp.JSON409)
	}

	if resp.StatusCode() != http.StatusNoContent {
		return fmt.Errorf(
			"RecordClient.Save: %w: got unexpected status code %v",
			ErrSession,
			resp.StatusCode(),
		)
	}

	return nil
}

// Cancel the recorded session and discard any recorded data. ctx is the
// context that will be passed to HTTP requests.
//
// Possible error codes:
//   - [ErrSessionNotFound] if the session is not active.
//   - [ErrSession] on any other failure.
func (client *RecordClient) CancelSession(ctx context.Context, sessionID types.RecordSessionID) error {
	resp, err := client.httpClient.CancelRecordSessionWithResponse(ctx, commonapi.SessionID(sessionID))
	if err != nil {
		return fmt.Errorf("RecordClient.Cancel: %w: %w", ErrSession, err)
	}

	if resp.JSON404 != nil {
		return convertErrorObject(resp.JSON404)
	}

	if resp.JSON409 != nil {
		return convertErrorObject(resp.JSON409)
	}

	if resp.StatusCode() != http.StatusNoContent {
		return fmt.Errorf("RecordClient.Cancel %w: got unexpected status code %v", ErrSession, resp.StatusCode())
	}

	return nil
}

// Begin recording a new conversation. ctx is the context that will be passed
// to HTTP requests.
//
// On success, returns a [ConversationRecorderClient] instance.
//
// Possible error codes:
//   - [ErrSessionNotFound] if the session is not active.
//   - [ErrSession] on any other failure.
func (client *RecordClient) StartNewConversation(ctx context.Context, sessionID types.RecordSessionID) (*ConversationRecorderClient, error) {
	resp, err := client.httpClient.StartConversationWithResponse(ctx, commonapi.SessionID(sessionID))
	if err != nil {
		return nil, fmt.Errorf("RecordClient.NewConversation: %w: %w", ErrSession, err)
	}

	if resp.JSON201 != nil {
		return &ConversationRecorderClient{
			httpClient: client.httpClient,
			sessionID:  commonapi.SessionID(sessionID),
			conversationID: resp.JSON201.ConversationId,
		}, nil
	}

	if resp.JSON404 != nil {
		return nil, convertErrorObject(resp.JSON404)
	}

	if resp.JSON409 != nil {
		return nil, convertErrorObject(resp.JSON409)
	}

	return nil, fmt.Errorf(
		"RecordClient.NewStream: %w: got unexpected status code %v",
		ErrSession,
		resp.StatusCode(),
	)
}
