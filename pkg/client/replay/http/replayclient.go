package http

import (
	"context"
	"fmt"
	"net/http"
	"time"

	commonapi "github.com/ivknv/netpb/pkg/api/openapi/common"
	replayapi "github.com/ivknv/netpb/pkg/api/openapi/replay/client"
	"github.com/ivknv/netpb/pkg/client/replay"
	"github.com/ivknv/netpb/pkg/types"
)

var _ replay.ReplayClient = (*HTTPReplayClient)(nil)

// HTTPReplayClient is a high-level client for running replay sessions.
type HTTPReplayClient struct {
	httpClient *replayapi.ClientWithResponses
}

// NewHTTPReplayClient creates a new [HTTPReplayClient] instance that will use the
// provided HTTP client and base URL for interacting with netpb replay API.
func NewHTTPReplayClient(baseURL string, httpclient *http.Client) *HTTPReplayClient {
	client, err := replayapi.NewClientWithResponses(baseURL, func(c *replayapi.Client) error {
		c.Client = httpclient
		return nil
	})
	if err != nil {
		// Should never happen
		panic(err)
	}

	return &HTTPReplayClient{httpClient: client}
}

func (client *HTTPReplayClient) StartSession(
	ctx context.Context,
	sessionKey types.ReplaySessionKey,
	config replay.ReplaySessionConfig,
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
			"ReplayClient.StartSession: %w",
			&replay.UnexpectedStatusError{StatusCode: resp.StatusCode()},
		)
	}
}

func (client *HTTPReplayClient) EndSession(ctx context.Context, sessionKey types.ReplaySessionKey) error {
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
			"ReplayClient.EndSession: %w",
			&replay.UnexpectedStatusError{StatusCode: resp.StatusCode()},
		)
	}

	return nil
}

func (client *HTTPReplayClient) DeleteSession(ctx context.Context, sessionKey types.ReplaySessionKey) error {
	resp, err := client.httpClient.DeleteReplaySessionWithResponse(ctx, commonapi.SessionKey(sessionKey))
	if err != nil {
		return fmt.Errorf("ReplayClient.DeleteSession: %w", err)
	}

	if resp.JSON404 != nil {
		return convertErrorObject(resp.JSON404)
	}

	if resp.StatusCode() != http.StatusNoContent {
		return fmt.Errorf(
			"ReplayClient.DeleteSession: %w",
			&replay.UnexpectedStatusError{StatusCode: resp.StatusCode()},
		)
	}

	return nil
}

func (client *HTTPReplayClient) FailSession(ctx context.Context, sessionKey types.ReplaySessionKey, explanation string) error {
	resp, err := client.httpClient.FailReplaySessionWithTextBodyWithResponse(ctx, commonapi.SessionKey(sessionKey), explanation)
	if err != nil {
		return fmt.Errorf("ReplayClient.FailSession: %w", err)
	}

	if resp.JSON404 != nil {
		return convertErrorObject(resp.JSON404)
	}

	if resp.StatusCode() != http.StatusNoContent {
		return fmt.Errorf(
			"ReplayClient.FailSession: %w",
			&replay.UnexpectedStatusError{StatusCode: resp.StatusCode()},
		)
	}

	return nil
}

func (client *HTTPReplayClient) ReplayConversation(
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
		"ReplayClient.ReplayConversation: %w",
		&replay.UnexpectedStatusError{StatusCode: resp.StatusCode()},
	)
}

func (client *HTTPReplayClient) WriteMessage(
	ctx context.Context,
	sessionKey types.ReplaySessionKey,
	replayID types.ConversationReplayID,
	slot types.Slot,
	params replay.WriteMessageParams,
) replay.MessageReplayWriterClient {
	return &HTTPMessageReplayWriterClient{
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

func (client *HTTPReplayClient) ReadMessage(
	ctx context.Context,
	sessionKey types.ReplaySessionKey,
	replayID types.ConversationReplayID,
	slot types.Slot,
	queryDelay *time.Duration,
) replay.MessageReplayReaderClient {
	return &HTTPMessageReplayReaderClient{
		ctx:                  ctx,
		httpClient:           client.httpClient,
		sessionKey:           sessionKey,
		conversationReplayID: replayID,
		slot:                 slot,
		queryDelay:           queryDelay,
	}
}
