package client

import (
	"context"
	"fmt"
	"net/http"

	recordapi "github.com/ivknv/netpb/pkg/api/openapi/record/client"
	"github.com/ivknv/netpb/pkg/types"
)

// High-level client keeps track of the stream state during a record
// session.
type StreamRecorderClient struct {
	httpclient *recordapi.ClientWithResponses
	sessionID  types.RecordSessionID
	streamID   types.StreamID
}

// Begin recording a new message within the current stream. ctx is the
// context that will be passed to gRPC method calls. Sender is the peer that is
// sending the data. Receiver is the peer that receives the data from the
// sender peer.
//
// Returns a [MessageRecorderClient] instance.
func (client *StreamRecorderClient) RecordMessage(
	ctx context.Context,
	sender types.Sender,
	receiver types.Receiver,
) *MessageRecorderClient {
	msgRecorderClient := MessageRecorderClient{
		httpclient: client.httpclient,
		sender:     sender,
		receiver:   receiver,
		sessionID:  client.sessionID,
		streamID:   client.streamID,
	}

	msgRecorderClient.startUpload(ctx)

	return &msgRecorderClient
}

// End the stream. This method must be called after the final message in the
// stream has been sent.
//
// Possible error codes:
//   - [ErrSessionNotFound] if the session is not active.
//   - [ErrSession] on any other failure.
func (client *StreamRecorderClient) Finalize(ctx context.Context) error {
	resp, err := client.httpclient.FinalizeStreamWithResponse(
		ctx,
		int64(client.sessionID),
		int64(client.streamID),
	)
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

type recordMessageResult struct {
	Response *recordapi.RecordMessageResp
	Err      error
}
