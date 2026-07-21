package client

import (
	"context"
	"fmt"
	"net/http"
	"time"

	replayapi "github.com/ivknv/netpb/pkg/api/openapi/replay/client"
	"github.com/ivknv/netpb/pkg/types"
)

// High-level client for running replay sessions.
//
// Each replay session has its own [ReplayClient] instance.
type ReplayClient struct {
	httpClient *replayapi.ClientWithResponses
}

// Configuration for [ReplayClient].
type ReplaySessionConfig struct {
	// Playbook name (database filename) of the previously recorded session that
	// should be replayed
	PlaybookName string

	// Maximum amount of time the session is allowed to stall while blocked by
	// the dispatch loop.
	StallTimeout time.Duration
}

// Creates a new [ReplayClient] instance that will use the provided HTTP client
// and base URL for interacting with netpb replay API.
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

// Starts the replay session with parameters specified by the passed config and
// using the provided context for sending the HTTP request.
//
// On success, returns ID of the started replay session. On failure,
// returns [ErrSession].
func (client *ReplayClient) StartSession(
	ctx context.Context,
	config ReplaySessionConfig,
) (types.ReplaySessionID, error) {
	stallTimeout := config.StallTimeout.Milliseconds()

	resp, err := client.httpClient.StartReplaySessionWithResponse(ctx, &replayapi.StartReplaySessionParams{
		PlaybookName:   config.PlaybookName,
		StallTimeoutMs: &stallTimeout,
	})
	if err != nil {
		return 0, fmt.Errorf("ReplayClient.StartSession: %w: %w", ErrSession, err)
	}

	if resp.JSON201 != nil {
		return types.ReplaySessionID(resp.JSON201.SessionId), nil
	} else {
		return 0, fmt.Errorf(
			"ReplayClient.StartSession: %w: got unexpected status code %v",
			ErrSession,
			resp.StatusCode(),
		)
	}
}

// Ends the replay session. If the replay session is not finished, will fail
// with an error. ctx is the context that will be passed to HTTP requests.
//
// Possible error codes:
//   - [ErrSessionNotFound] if the session is not active.
//   - [ErrSessionNotDone] if the session is not done yet.
//   - [ErrSession] on any other failure.
func (client *ReplayClient) EndSession(ctx context.Context, sessionID types.ReplaySessionID) error {
	resp, err := client.httpClient.EndReplaySessionWithResponse(ctx, int64(sessionID))
	if err != nil {
		return fmt.Errorf("ReplayClient.EndSession: %w: %w", ErrSession, err)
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
			ErrSession,
			resp.StatusCode(),
		)
	}

	return nil
}

// Cancels the replay session. ctx is the context that will be passed to HTTP
// requests.
//
// Possible error codes:
//   - [ErrSessionNotFound] if the session is not active.
//   - [ErrSession] on any other failure.
func (client *ReplayClient) CancelSession(ctx context.Context, sessionID types.ReplaySessionID) error {
	resp, err := client.httpClient.CancelReplaySessionWithResponse(ctx, int64(sessionID))
	if err != nil {
		return fmt.Errorf("ReplayClient.CancelSession: %w: %w", ErrSession, err)
	}

	if resp.JSON404 != nil {
		return convertErrorObject(resp.JSON404)
	}

	if resp.StatusCode() != http.StatusNoContent {
		return fmt.Errorf(
			"ReplayClient.CancelSession: %w: got unexpected status code %v",
			ErrSession,
			resp.StatusCode(),
		)
	}

	return nil
}

// Starts a stream replay. agentRole and serverRole specify roles of the
// agent (client) and server respectively. For example, if the [ReplayClient]
// acts on behalf of an HTTP client it's role could be "http-client", while the
// serverRole would be "http-server". The values of these parameters can be
// arbitrary, but they must correspond to sender and receiver values present in
// the replayed session database. ctx is the context that will be passed to
// HTTP requests.
//
// Returns a [StreamReplayClient] instance.
func (client *ReplayClient) ReplayStream(
	ctx context.Context,
	sessionID types.ReplaySessionID,
	agentRole types.AgentRole,
	serverRole types.ServerRole,
) *StreamReplayClient {
	return &StreamReplayClient{
		ctx:          ctx,
		httpclient:   client.httpClient,
		sessionID:    sessionID,
		agentRole:    agentRole,
		serverRole:   serverRole,
		requireMatch: true,
	}
}
