package base

import (
	"context"
	"fmt"

	recordpb "github.com/ivknv/netpb/pkg/api/record/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// High-level client keeps track of the conversation state during a record
// session.
type ConversationRecorderClient struct {
	client recordpb.RecordServiceClient
	sessionID int64
	conversationID int64
	conversationStarted bool
}

// Begin recording a new flow within the current conversation. ctx is the
// context that will be passed to gRPC method calls. Sender is the peer that is
// sending the data. Receiver is the peer that receives the data from the
// sender peer.
//
// On success, returns a [FlowRecorderClient] instance.
//
// Possible error codes:
//   - [ErrSessionNotFound] if the session is not active.
//   - gRPC errors otherwise.
func (client *ConversationRecorderClient) RecordFlow(
	ctx context.Context,
	sender string,
	receiver string,
) (*FlowRecorderClient, error) {
	stream, err := client.client.RecordFlow(ctx)
	if err != nil {
		return nil, err
	}

	err = stream.Send(&recordpb.RecordFlowCommand{
		Command: &recordpb.RecordFlowCommand_Headers{
			Headers: &recordpb.FlowHeadersCommand{
				SessionId: client.sessionID,
				ConversationId: client.conversationID,
				StartOfConversation: !client.conversationStarted,
				Sender: sender,
				Receiver: receiver,
			},
		},
	})
	if err != nil {
		return nil, err
	}

	client.conversationStarted = true

	return &FlowRecorderClient{stream: stream}, nil
}

// End the conversation. This method must be called after the final flow in the
// conversation has been sent.
//
// Possible error codes:
//   - [ErrSessionNotFound] if the session is not active.
//   - gRPC errors otherwise.
func (client *ConversationRecorderClient) End(ctx context.Context) error {
	_, err := client.client.EndConversation(ctx, &recordpb.EndConversationRequest{
		SessionId: client.sessionID,
		ConversationId: client.conversationID,
	})
	if err != nil {
		if st, ok := status.FromError(err); ok {
			if st.Code() == codes.NotFound {
				return fmt.Errorf("%w: %v", ErrSessionNotFound, err)
			}
		}

		return err
	}

	return nil
}
