package base

import (
	"context"
	"fmt"
	"net/http"
	"time"

	replayapi "github.com/ivknv/netpb/pkg/api/openapi/replay/client"
)

// High-level client for running replay sessions.
//
// Each replay session has its own [ReplayClient] instance.
type ReplayClient struct {
	httpclient *replayapi.ClientWithResponses
	sessionID  int64
}

// Configuration for [ReplayClient].
type ReplayClientConfig struct {
	// Session name (database filename) of the previously recorded session that
	// should be replayed
	SessionName string

	// Maximum amount of time the session is allowed to stall while blocked by
	// the dispatch loop.
	StallTimeout time.Duration
}

// Starts the replay session using the provided HTTP client instance and base
// URL. ctx is the context that will be passed to HTTP requests. config is the
// configuration for the replay session.
//
// On success, returns a [ReplayClient] instance. On failure, returns [ErrSession].
func StartReplaySession(
	ctx context.Context,
	baseURL string,
	httpclient *http.Client,
	config ReplayClientConfig,
) (*ReplayClient, error) {
	client, err := replayapi.NewClientWithResponses(baseURL, func(c *replayapi.Client) error {
		c.Client = httpclient
		return nil
	})
	if err != nil {
		return nil, fmt.Errorf("StartReplaySession: %w: %w", ErrSession, err)
	}

	stallTimeout := config.StallTimeout.Milliseconds()

	resp, err := client.StartReplaySessionWithResponse(ctx, &replayapi.StartReplaySessionParams{
		PlaybookName:   config.SessionName,
		StallTimeoutMs: &stallTimeout,
	})
	if err != nil {
		return nil, fmt.Errorf("StartReplaySession: %w: %w", ErrSession, err)
	}

	if resp.JSON201 != nil {
		return &ReplayClient{httpclient: client, sessionID: resp.JSON201.SessionId}, nil
	} else {
		return nil, fmt.Errorf(
			"StartReplaySession: %w: got unexpected status code %v",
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
func (client *ReplayClient) End(ctx context.Context) error {
	resp, err := client.httpclient.EndReplaySessionWithResponse(ctx, client.sessionID)
	if err != nil {
		return fmt.Errorf("ReplayClient.End: %w: %w", ErrSession, err)
	}

	if resp.JSON404 != nil {
		return convertErrorObject(resp.JSON404)
	}

	if resp.JSON409 != nil {
		return convertErrorObject(resp.JSON409)
	}

	if resp.StatusCode() != http.StatusNoContent {
		return fmt.Errorf(
			"ReplayClient.End: %w: got unexpected status code %v",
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
func (client *ReplayClient) Cancel(ctx context.Context) error {
	resp, err := client.httpclient.CancelReplaySessionWithResponse(ctx, client.sessionID)
	if err != nil {
		return fmt.Errorf("ReplayClient.Cancel: %w: %w", ErrSession, err)
	}

	if resp.JSON404 != nil {
		return convertErrorObject(resp.JSON404)
	}

	if resp.StatusCode() != http.StatusNoContent {
		return fmt.Errorf(
			"ReplayClient.Cancel: %w: got unexpected status code %v",
			ErrSession,
			resp.StatusCode(),
		)
	}

	return nil
}

// Starts a conversation replay. clientRole and serverRole specify roles of
// client and server respectively. For example, if the [ReplayClient] acts on
// behalf of an HTTP client it's role could be "http-client", while the
// serverRole would be "http-server". The values of these parameters can be
// arbitrary, but they must correspond to sender and receiver values present in
// the replayed session database. ctx is the context that will be passed to
// HTTP requests.
//
// Returns a [ConversationReplayClient] instance.
func (client *ReplayClient) ReplayConversation(
	ctx context.Context,
	clientRole string,
	serverRole string,
) *ConversationReplayClient {
	return &ConversationReplayClient{
		ctx:          ctx,
		httpclient:   client.httpclient,
		sessionID:    client.sessionID,
		clientRole:   clientRole,
		serverRole:   serverRole,
		requireMatch: true,
	}
}
