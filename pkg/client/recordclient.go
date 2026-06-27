package base

import (
	"context"
	"fmt"
	"net/http"

	recordapi "github.com/ivknv/netpb/pkg/api/openapi/record/client"
)

// High-level client for recording playbooks. It internally uses the HTTP API.
// Each record session has its own [RecordClient] instance.
type RecordClient struct {
	httpclient *recordapi.ClientWithResponses
	sessionID int64
}

// Configuration for [RecordClient]
type RecordClientConfig struct {
	// Output database filename
	PlaybookName string

	// Chunk size that will be used during recording. All recorded data will be
	// broken down into chunks of this size (in bytes).
	ChunkSize int
}

// Starts a new record session using the provided HTTP client instance and base
// URL. ctx is the context that will be passed to HTTP requests. config is the
// configuration for the record session.
//
// On success, returns a [RecordClient] instance. On failure, returns [ErrSession].
func StartRecordSession(
	ctx context.Context,
	baseURL string,
	httpclient *http.Client,
	config RecordClientConfig,
) (*RecordClient, error) {
	client, err := recordapi.NewClientWithResponses(baseURL, func(c *recordapi.Client) error {
		c.Client = httpclient
		return nil
	})
	if err != nil {
		return nil, fmt.Errorf("StartRecordSession: %w: %w", ErrSession, err)
	}

	chunkSize := int64(config.ChunkSize)

	resp, err := client.StartRecordSessionWithResponse(ctx, &recordapi.StartRecordSessionParams{
		PlaybookName: config.PlaybookName,
		ChunkSize: &chunkSize,
	})

	if err != nil {
		return nil, fmt.Errorf("StartRecordSession: %w: %w", ErrSession, err)
	}

	if resp.JSON201 != nil {
		return &RecordClient{httpclient: client, sessionID: resp.JSON201.SessionId}, nil
	} else {
		return nil, fmt.Errorf(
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
func (client *RecordClient) Save(ctx context.Context) error {
	resp, err := client.httpclient.SavePlaybookWithResponse(ctx, client.sessionID)
	if err != nil {
		return fmt.Errorf("RecordClient.Save: %w: %w", ErrSession, err)
	}

	if resp.JSON404 != nil {
		return fmt.Errorf("%w: %v", ErrSessionNotFound, resp.JSON404.Message)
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
func (client *RecordClient) Cancel(ctx context.Context) error {
	resp, err := client.httpclient.CancelRecordSessionWithResponse(ctx, client.sessionID)
	if err != nil {
		return fmt.Errorf("RecordClient.Cancel: %w: %w", ErrSession, err)
	}

	if resp.JSON404 != nil {
		return fmt.Errorf("%w: %v", ErrSessionNotFound, resp.JSON404.Message)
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
func (client *RecordClient) NewConversation(ctx context.Context) (*ConversationRecorderClient, error) {
	resp, err := client.httpclient.StartConversationWithResponse(ctx, client.sessionID)
	if err != nil {
		return nil, fmt.Errorf("RecordClient.NewConversation: %w: %w", ErrSession, err)
	}

	if resp.JSON201 != nil {
		return &ConversationRecorderClient{
			httpclient: client.httpclient,
			sessionID: client.sessionID,
			conversationID: resp.JSON201.ConversationId,
		}, nil
	}

	if resp.JSON404 != nil {
		return nil, fmt.Errorf("%w: %v", ErrSessionNotFound, resp.JSON404.Message)
	}

	return nil, fmt.Errorf(
		"RecordClient.NewConversation: %w: got unexpected status code %v",
		ErrSession,
		resp.StatusCode(),
	)
}
