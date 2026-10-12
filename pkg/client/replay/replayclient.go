package replay

import (
	"context"
	"fmt"
	"net/http"
	"time"

	commonapi "github.com/ivknv/netpb/pkg/api/openapi/common"
	replayapi "github.com/ivknv/netpb/pkg/api/openapi/replay/client"
	"github.com/ivknv/netpb/pkg/types"
)

// ReplayClient is a high-level client for running replay sessions.
type ReplayClient struct {
	httpClient *replayapi.ClientWithResponses
}

// ReplaySessionConfig is a configuration for [ReplayClient].
type ReplaySessionConfig struct {
	// Playbook name (database filename) of the previously recorded session that
	// should be replayed
	PlaybookName string

	// Maximum amount of time the session is allowed to stall while blocked by
	// the dispatch loop. If zero, disables stall timeout.
	StallTimeout time.Duration

	// QueryDelay is a duration of time after which the database is queried in
	// an attempt to detect a replay mismatch instead of waiting for the
	// session to stall.
	//
	// Bigger value reduces the database overhead but may delay replay mismatch
	// detection in some case. For most cases, a small value like 50
	// milliseconds is recommended.
	//
	// If nil, a default query delay is used.
	QueryDelay *time.Duration
}

// NewReplayClient creates a new [ReplayClient] instance that will use the
// provided HTTP client and base URL for interacting with netpb replay API.
func NewReplayClient(baseURL string, httpclient *http.Client) *ReplayClient {
	client, err := replayapi.NewClientWithResponses(baseURL, func(c *replayapi.Client) error {
		c.Client = httpclient
		return nil
	})
	if err != nil {
		// Should never happen
		panic(err)
	}

	return &ReplayClient{httpClient: client}
}

// StartSession starts the replay session with parameters specified by the
// passed config and using the provided context for sending the HTTP request.
//
// The session key must uniquely identify the session. If the session with the
// specified key already exists, the method will fail with [ErrSessionExists].
//
// Possible errors:
//   - [ErrSessionExists] if the session already exists.
//   - [ErrInvalidPlaybookFilename] if the requested playbook filename is invalid.
//   - [ErrCannotOpenPlaybook] if the requested playbook cannot be open.
func (client *ReplayClient) StartSession(
	ctx context.Context,
	sessionKey types.ReplaySessionKey,
	config ReplaySessionConfig,
) error {
	stallTimeoutMs := config.StallTimeout.Milliseconds()
	var queryDelayMs *int64

	if config.QueryDelay != nil {
		queryDelayMs = new(config.QueryDelay.Milliseconds())
	}

	resp, err := client.httpClient.StartReplaySessionWithResponse(
		ctx,
		commonapi.SessionKey(sessionKey),
		&replayapi.StartReplaySessionParams{
			PlaybookName:   config.PlaybookName,
			StallTimeoutMs: &stallTimeoutMs,
			QueryDelayMs:   queryDelayMs,
		},
	)
	if err != nil {
		return fmt.Errorf("ReplayClient.StartSession: %w", err)
	}

	if resp.StatusCode() == http.StatusCreated {
		return nil
	} else if resp.JSON400 != nil {
		return convertErrorObject(resp.JSON400)
	} else if resp.JSON404 != nil {
		return convertErrorObject(resp.JSON404)
	} else if resp.JSON409 != nil {
		return convertErrorObject(resp.JSON409)
	} else {
		return fmt.Errorf(
			"ReplayClient.StartSession: %w: got unexpected status code %v",
			ErrUnknown,
			resp.StatusCode(),
		)
	}
}

// EndSession ends the replay session. If the replay session is not finished,
// will fail with an error. ctx is the context that will be passed to HTTP
// requests.
//
// Possible errors:
//   - [ErrSessionNotFound] if the replay session does not exist.
//   - [ErrReplayNotDone] if the replay session is not done yet.
func (client *ReplayClient) EndSession(ctx context.Context, sessionKey types.ReplaySessionKey) error {
	resp, err := client.httpClient.EndReplaySessionWithResponse(ctx, commonapi.SessionKey(sessionKey))
	if err != nil {
		return fmt.Errorf("ReplayClient.EndSession: %w", err)
	}

	if resp.JSON404 != nil {
		return convertErrorObject(resp.JSON404)
	}

	if resp.JSON409 != nil {
		return convertErrorObject(resp.JSON409)
	}

	if resp.StatusCode() != http.StatusNoContent {
		return fmt.Errorf(
			"ReplayClient.EndSession: %w: got unexpected status code %v",
			ErrUnknown,
			resp.StatusCode(),
		)
	}

	return nil
}

// DeleteSession cancels and deletes the replay session. ctx is the context
// that will be passed to HTTP requests.
//
// Possible errors:
//   - [ErrSessionNotFound] if the replay session is not found.
func (client *ReplayClient) DeleteSession(ctx context.Context, sessionKey types.ReplaySessionKey) error {
	resp, err := client.httpClient.DeleteReplaySessionWithResponse(ctx, commonapi.SessionKey(sessionKey))
	if err != nil {
		return fmt.Errorf("ReplayClient.DeleteSession: %w", err)
	}

	if resp.JSON404 != nil {
		return convertErrorObject(resp.JSON404)
	}

	if resp.StatusCode() != http.StatusNoContent {
		return fmt.Errorf(
			"ReplayClient.DeleteSession: %w: got unexpected status code %v",
			ErrUnknown,
			resp.StatusCode(),
		)
	}

	return nil
}

// FailSession fails the replay session with an explanation. ctx is the context that will
// be passed to HTTP requests. The explanation string must be under 32 KiB,
// otherwise it may be truncated.
//
// Possible errors:
//   - [ErrSessionNotFound] if the replay session is not found.
func (client *ReplayClient) FailSession(ctx context.Context, sessionKey types.ReplaySessionKey, explanation string) error {
	resp, err := client.httpClient.FailReplaySessionWithTextBodyWithResponse(ctx, commonapi.SessionKey(sessionKey), explanation)
	if err != nil {
		return fmt.Errorf("ReplayClient.FailSession: %w", err)
	}

	if resp.JSON404 != nil {
		return convertErrorObject(resp.JSON404)
	}

	if resp.StatusCode() != http.StatusNoContent {
		return fmt.Errorf(
			"ReplayClient.FailSession: %w: got unexpected status code %v",
			ErrUnknown,
			resp.StatusCode(),
		)
	}

	return nil
}

// ReplayConversation starts a conversation replay. agentRole and serverRole
// specify roles of the agent (client) and server respectively. For example, if
// the [ReplayClient] acts on behalf of an HTTP client it's role could be
// "http-client", while the serverRole would be "http-server". The values of
// these parameters can be arbitrary, but they must correspond to sender and
// receiver values present in the replayed session database. ctx is the context
// that will be passed to HTTP requests.
//
// Possible errors:
//   - [ErrSessionNotFound] if the replay session is not found.
//   - [ErrReplayDone] if the replay session is already done.
//
// Returns the ID of a newly started conversation replay on success.
func (client *ReplayClient) ReplayConversation(
	ctx context.Context,
	sessionKey types.ReplaySessionKey,
	agentRole types.AgentRole,
	serverRole types.ServerRole,
) (types.ConversationReplayID, error) {
	resp, err := client.httpClient.ReplayConversationWithResponse(
		ctx,
		commonapi.SessionKey(sessionKey),
		&replayapi.ReplayConversationParams{
			AgentRole:  commonapi.PeerName(agentRole),
			ServerRole: commonapi.PeerName(serverRole),
		},
	)
	if err != nil {
		return 0, fmt.Errorf("ReplayClient.ReplayConversation: %w", err)
	}

	if resp.JSON400 != nil {
		return 0, convertErrorObject(resp.JSON400)
	}

	if resp.JSON404 != nil {
		return 0, convertErrorObject(resp.JSON404)
	}

	if resp.JSON409 != nil {
		return 0, convertErrorObject(resp.JSON409)
	}

	if resp.JSON201 != nil {
		return types.ConversationReplayID(resp.JSON201.ConversationReplayId), nil
	}

	return 0, fmt.Errorf(
		"ReplayClient.ReplayConversation: %w: unexpected status code %v",
		ErrUnknown,
		resp.StatusCode(),
	)
}

// WriteMessageParams groups parameters for [ReplayClient.WriteMessage].
type WriteMessageParams struct {
	EndOfStream       bool           // If set, marks the message as end of stream
	EndOfConversation bool           // If set, marks the message as end of conversation
	QueryDelay        *time.Duration // See [ReplaySessionConfig.QueryDelay]
}

// WriteMessage creates a [MessageReplayWriterClient] instance, that can be
// written into. sessionID, replayID and stream's slot number are used to
// identify what stream the message is part of. Additional parameters are
// specified by [WriteMessageParams].
//
// Provided context will be used by the returned [MessageReplayWriterClient].
func (client *ReplayClient) WriteMessage(
	ctx context.Context,
	sessionKey types.ReplaySessionKey,
	replayID types.ConversationReplayID,
	slot types.Slot,
	params WriteMessageParams,
) *MessageReplayWriterClient {
	return &MessageReplayWriterClient{
		ctx:                  ctx,
		httpClient:           client.httpClient,
		sessionKey:           sessionKey,
		conversationReplayID: replayID,
		slot:                 slot,
		queryDelay:           params.QueryDelay,
		endOfStream:          params.EndOfStream,
		endOfConversation:    params.EndOfConversation,
	}
}

// ReadMessage creates a [MessageReplayReaderClient] instance, that can be
// read from. sessionID, replayID and stream's slot number are used to
// identify what stream the message is part of. For explanation of queryDelay,
// see [ReplaySessionConfig.QueryDelay].
//
// Provided context will be used by the returned [MessageReplayReaderClient].
func (client *ReplayClient) ReadMessage(
	ctx context.Context,
	sessionKey types.ReplaySessionKey,
	replayID types.ConversationReplayID,
	slot types.Slot,
	queryDelay *time.Duration,
) *MessageReplayReaderClient {
	return &MessageReplayReaderClient{
		ctx:                  ctx,
		httpClient:           client.httpClient,
		sessionKey:           sessionKey,
		conversationReplayID: replayID,
		slot:                 slot,
		queryDelay:           queryDelay,
	}
}
