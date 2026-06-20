package base

import (
	"context"
	"fmt"

	recordpb "github.com/ivknv/netpb/pkg/api/record/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// High-level client for recording sessions. It generally mirrors the gRPC
// client for RecordService but without requiring the use of associated gRPC
// message types.
//
// Each record session has its own [RecordClient] instance.
type RecordClient struct {
	client recordpb.RecordServiceClient
	sessionID int64
}

// Configuration for [RecordClient]
type RecordClientConfig struct {
	// Output database filename
	SessionName string

	// Chunk size that will be used during recording. All recorded data will be
	// broken down into chunks of this size (in bytes).
	ChunkSize int
}

// Starts a new record session. conn is a gRPC client connection that will be
// used to send gRPC requests. ctx is the context that will be passed to gRPC
// method calls. config is the configuration for the record session.
//
// On success, returns a [RecordClient] instance. On failure, returns the gRPC
// error unchanged that caused it.
func StartRecordSession(
	conn *grpc.ClientConn,
	ctx context.Context,
	config RecordClientConfig,
) (*RecordClient, error) {
	client := recordpb.NewRecordServiceClient(conn)

	chunkSize := int64(config.ChunkSize)

	resp, err := client.Start(ctx, &recordpb.StartRequest{
		SessionName: config.SessionName,
		ChunkSize: &chunkSize,
	})

	if err != nil {
		return nil, err
	}

	return &RecordClient{client: client, sessionID: resp.SessionId}, nil
}

// Ends and saves the recorded session. ctx is the context that will be passed
// to gRPC method calls.
//
// Possible error codes:
//   - [ErrSessionNotFound] if the session is not active.
//   - gRPC errors otherwise.
func (client *RecordClient) Save(ctx context.Context) error {
	_, err := client.client.Save(ctx, &recordpb.SaveRequest{SessionId: client.sessionID})
	if err != nil {
		if st, ok := status.FromError(err); ok {
			if st.Code() == codes.NotFound {
				return fmt.Errorf("%w: %v", ErrSessionNotFound, err)
			}
		}
	}

	return err
}

// Cancel the recorded session and discard any recorded data. ctx is the
// context that will be passed to gRPC method calls.
//
// Possible error codes:
//   - [ErrSessionNotFound] if the session is not active.
//   - gRPC errors otherwise.
func (client *RecordClient) Cancel(ctx context.Context) error {
	_, err := client.client.Cancel(ctx, &recordpb.CancelRequest{SessionId: client.sessionID})
	if err != nil {
		if st, ok := status.FromError(err); ok {
			if st.Code() == codes.NotFound {
				return fmt.Errorf("%w: %v", ErrSessionNotFound, err)
			}
		}
	}

	return err
}

// Begin recording a new conversation. ctx is the
// context that will be passed to gRPC method calls.
//
// On success, returns a [ConversationRecorderClient] instance.
//
// Possible error codes:
//   - [ErrSessionNotFound] if the session is not active.
//   - gRPC errors otherwise.
func (client *RecordClient) NewConversation(ctx context.Context) (*ConversationRecorderClient, error) {
	resp, err := client.client.NewConversation(ctx, &recordpb.NewConversationRequest{
		SessionId: client.sessionID,
	})
	if err != nil {
		if st, ok := status.FromError(err); ok {
			if st.Code() == codes.NotFound {
				return nil, fmt.Errorf("%w: %v", ErrSessionNotFound, err)
			}
		}

		return nil, err
	}

	return &ConversationRecorderClient{
		client: client.client,
		sessionID: client.sessionID,
		conversationID: resp.ConversationId,
	}, nil
}
