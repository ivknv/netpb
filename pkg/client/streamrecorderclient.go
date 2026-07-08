package client

import (
	"context"
	"fmt"
	"net/http"

	recordapi "github.com/ivknv/netpb/pkg/api/openapi/record/client"
)

// High-level client keeps track of the stream state during a record
// session.
type StreamRecorderClient struct {
	httpclient     *recordapi.ClientWithResponses
	sessionID      int64
	streamID int64
}

// Begin recording a new message within the current stream. ctx is the
// context that will be passed to gRPC method calls. Sender is the peer that is
// sending the data. Receiver is the peer that receives the data from the
// sender peer.
//
// Returns a [MessageRecorderClient] instance.
func (client *StreamRecorderClient) CreateMessage(
	ctx context.Context,
	sender string,
	receiver string,
	info map[string]any,
) (*MessageRecorderClient, error) {
	params := recordapi.CreateMessageParams{Sender: sender, Receiver: receiver}

	resp, err := client.httpclient.CreateMessageWithResponse(
		ctx,
		client.sessionID,
		client.streamID,
		&params,
		recordapi.CreateMessageJSONRequestBody(info),
	)

	if err != nil {
		return nil, fmt.Errorf("StreamRecorderClient.CreateMessage: %w: %w", ErrSession, err)
	}

	if resp.JSON404 != nil {
		return nil, convertErrorObject(resp.JSON404)
	}

	if resp.JSON409 != nil {
		return nil, convertErrorObject(resp.JSON409)
	}

	var msgID int64
	if resp.JSON201 != nil {
		msgID = resp.JSON201.MessageId
	} else {
		return nil, fmt.Errorf(
			"StreamRecorderClient.CreateMessage: %w: got unexpected status code %v",
			ErrSession,
			resp.StatusCode(),
		)
	}

	msgRecorderClient := MessageRecorderClient{
		httpclient:     client.httpclient,
		sessionID:      client.sessionID,
		streamID: client.streamID,
		msgID:         msgID,
	}

	msgRecorderClient.startUpload(ctx)

	return &msgRecorderClient, nil
}

// End the stream. This method must be called after the final message in the
// stream has been sent.
//
// Possible error codes:
//   - [ErrSessionNotFound] if the session is not active.
//   - [ErrSession] on any other failure.
func (client *StreamRecorderClient) Finalize(ctx context.Context) error {
	resp, err := client.httpclient.FinalizeStreamWithResponse(ctx, client.sessionID, client.streamID)
	if err != nil {
		return fmt.Errorf("StreamRecorderClient.Finalize: %w: %w", ErrSession, err)
	}

	if resp.JSON404 != nil {
		return convertErrorObject(resp.JSON404)
	}

	if resp.JSON409 != nil {
		return convertErrorObject(resp.JSON409)
	}

	if resp.StatusCode() != http.StatusNoContent {
		return fmt.Errorf(
			"StreamRecorderClient.Finalize: %w: got unexpected status code %v",
			ErrSession,
			resp.StatusCode(),
		)
	}

	return nil
}

type putMessageResult struct {
	Response *recordapi.PutMessageResp
	Err      error
}
