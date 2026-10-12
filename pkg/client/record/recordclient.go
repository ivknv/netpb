package record

import (
	"context"
	"fmt"
	"net/http"

	commonapi "github.com/ivknv/netpb/pkg/api/openapi/common"
	recordapi "github.com/ivknv/netpb/pkg/api/openapi/record/client"
	"github.com/ivknv/netpb/pkg/types"
)

// RecordClient is a high-level client for recording playbooks. It internally
// uses the HTTP API. Each record session has its own [RecordClient]
// instance.
type RecordClient struct {
	baseURL    string
	httpClient *recordapi.ClientWithResponses
}

// RecordSessionConfig is a configuration for [RecordClient.StartSession]
type RecordSessionConfig struct {
	// Output database filename
	PlaybookName string

	// Chunk size that will be used during recording. All recorded data will be
	// broken down into chunks of this size (in bytes).
	ChunkSize int
}

// NewRecordClient creates a new [RecordClient] instance using the provided
// HTTP client and base URL.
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

// StartSession starts a new record session using the provided config and
// context for sending an HTTP request.
//
// The session key must uniquely identify the session. If the session with the
// specified key already exists, the method will fail with [ErrSessionExists].
//
// Possible errors:
//   - [ErrSessionExists] if the session already exists.
//   - [ErrInvalidPlaybookFilename] if the config specified an invalid playbook filename.
//   - [ErrCannotCreatePlaybook] if the playbook cannot be created.
func (client *RecordClient) StartSession(
	ctx context.Context,
	sessionKey types.RecordSessionKey,
	config RecordSessionConfig,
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
			"StartRecordSession: %w: got unexpected status code %v",
			ErrUnknown,
			resp.StatusCode(),
		)
	}
}

// SavePlaybook ends and saves the recorded session. ctx is the context that
// will be passed to HTTP requests.
//
// Possible errors:
//   - [ErrSessionNotFound] if the recording session is not found.
//   - [ErrUnfinishedConversations] if there are unfinished conversations.
func (client *RecordClient) SavePlaybook(ctx context.Context, sessionKey types.RecordSessionKey) error {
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
			"RecordClient.Save: %w: got unexpected status code %v",
			ErrUnknown,
			resp.StatusCode(),
		)
	}

	return nil
}

// CancelSession cancels the recorded session and discard any recorded data.
// ctx is the context that will be passed to HTTP requests.
//
// Possible errors:
//   - [ErrSessionNotFound] if the recording session is not found.
func (client *RecordClient) CancelSession(ctx context.Context, sessionKey types.RecordSessionKey) error {
	resp, err := client.httpClient.DeleteRecordSessionWithResponse(ctx, commonapi.SessionKey(sessionKey))
	if err != nil {
		return fmt.Errorf("RecordClient.Cancel: %w", err)
	}

	if resp.JSON404 != nil {
		return convertErrorObject(resp.JSON404)
	}

	if resp.StatusCode() != http.StatusNoContent {
		return fmt.Errorf(
			"RecordClient.Cancel %w: got unexpected status code %v",
			ErrUnknown,
			resp.StatusCode(),
		)
	}

	return nil
}

// StartNewConversation begins recording a new conversation. ctx is the context
// that will be passed to HTTP requests.
//
// On success, returns the ID of a newly started conversation.
//
// Possible error codes:
//   - [ErrSessionNotFound] if the recording session is not found.
func (client *RecordClient) StartNewConversation(ctx context.Context, sessionKey types.RecordSessionKey) (types.ConversationID, error) {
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
		"RecordClient.StartNewConversation: %w: got unexpected status code %v",
		ErrUnknown,
		resp.StatusCode(),
	)
}

// DiscardConversation discards a previously started conversation if it's empty.
//
// Possible error codes:
//   - [ErrSessionNotFound] if the recording session is not found.
//   - [ErrConversationNotFound] if the conversation is not found.
//   - [ErrConversationNotEmpty] if the conversation was not empty.
func (client *RecordClient) DiscardConversation(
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
		"RecordClient.DiscardConversation: %w: got unexpected status code %v",
		ErrUnknown,
		resp.StatusCode(),
	)
}

// RecordMessageParams groups together parameters for
// [RecordClient.RecordMessage].
type RecordMessageParams struct {
	Sender            types.Sender   // Message's sender peer's name
	Receiver          types.Receiver // Message's receiver peer's name
	EndOfStream       bool           // Flag that indicates end of stream if set
	EndOfConversation bool           // Flag that indicates end of conversation if set
}

// RecordMessage begins recording a new message within the stream identified by
// the sessionID, conversationID and stream's slot number. Message's direction
// and flags are specified by [RecordMessageParams].
//
// Returns a [MessageRecorderClient] instance, it uses the passed context.
func (client *RecordClient) RecordMessage(
	ctx context.Context,
	sessionKey types.RecordSessionKey,
	conversationID types.ConversationID,
	slot types.Slot,
	params RecordMessageParams,
) *MessageRecorderClient {
	msgRecorderClient := MessageRecorderClient{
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
