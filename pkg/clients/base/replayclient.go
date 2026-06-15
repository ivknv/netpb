package base

import (
	"context"
	"fmt"
	"time"

	replaypb "github.com/ivknv/netpb/pkg/api/replay/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	durationpb "google.golang.org/protobuf/types/known/durationpb"
)

// High-level client for running replay sessions. It generally mirrors the gRPC
// client for ReplayService but without requiring the use of associated gRPC
// message types.
//
// Each replay session has its own [ReplayClient] instance.
type ReplayClient struct {
	client    replaypb.ReplayServiceClient
	sessionID int64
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

// Starts the replay session. conn is a gRPC client connection that will be
// used to send gRPC requests. ctx is the context that will be passed to gRPC
// method calls. config is the configuration for the replay session.
//
// On success, returns a [ReplayClient] instance. On failure, returns the
// gRPC error unchanged that caused it.
func StartReplaySession(
	conn *grpc.ClientConn,
	ctx context.Context,
	config ReplayClientConfig,
) (*ReplayClient, error) {
	client := replaypb.NewReplayServiceClient(conn)

	resp, err := client.Start(ctx, &replaypb.StartRequest{
		SessionName:  config.SessionName,
		StallTimeout: durationpb.New(config.StallTimeout),
	})
	if err != nil {
		return nil, err
	}

	return &ReplayClient{client: client, sessionID: resp.SessionId}, nil
}

// Ends the replay session. If the replay session is not finished, will fail
// with an error. ctx is the context that will be passed to gRPC method
// calls.
//
// Possible error codes:
//   - [ErrSessionNotFound] if the session is not active.
//   - [ErrSessionNotDone] if the session is not done yet.
//   - gRPC errors otherwise.
func (client *ReplayClient) End(ctx context.Context) error {
	_, err := client.client.End(ctx, &replaypb.EndRequest{SessionId: client.sessionID})
	if err != nil {
		if st, ok := status.FromError(err); ok {
			switch (st.Code()) {
			case codes.NotFound: 
				return fmt.Errorf("%w: %v", ErrSessionNotFound, err)
			case codes.FailedPrecondition:
				return fmt.Errorf("%w: %v", ErrSessionNotDone, err)
			}
		}
	}

	return err
}

// Cancels the replay session. ctx is the context that will be passed to gRPC
// method calls.
//
// Possible error codes:
//   - [ErrSessionNotFound] if the session is not active.
//   - gRPC errors otherwise.
func (client *ReplayClient) Cancel(ctx context.Context) error {
	_, err := client.client.Cancel(ctx, &replaypb.CancelRequest{SessionId: client.sessionID})
	if err != nil {
		if st, ok := status.FromError(err); ok {
			if st.Code() == codes.NotFound {
				return fmt.Errorf("%w: %v", ErrSessionNotFound, err)
			}
		}
	}

	return err
}

// Starts a conversation replay. clientRole and serverRole specify roles of
// client and server respectively. For example, if the [ReplayClient]
// acts on behalf of an HTTP client it's role could be "http-client", while the
// serverRole would be "http-server". The values of these parameters can be
// arbitrary, but they must correspond to sender and receiver values present in
// the replayed session database. ctx is the context that will be passed to
// gRPC method calls.
//
// On success, returns a [ConversationReplayClient] instance.
//
// Possible error codes:
//   - [ErrSessionNotFound] if the session is not active.
//   - gRPC errors otherwise.
func (client *ReplayClient) ReplayConversation(
	ctx context.Context,
	clientRole string,
	serverRole string,
) (*ConversationReplayClient, error) {
	stream, err := client.client.ReplayConversation(ctx)
	if err != nil {
		return nil, err
	}

	err = stream.Send(&replaypb.ReplayCommand{
		Command: &replaypb.ReplayCommand_Headers{
			Headers: &replaypb.HeadersCommand{
				SessionId:  client.sessionID,
				ClientRole: clientRole,
				ServerRole: serverRole,
			},
		},
	})
	if err != nil {
		return nil, err
	}

	// We expect an empty acknowledgement or an error from the server after
	// sending HeadersCommand
	_, err = stream.Recv()
	if err != nil {
		if st, ok := status.FromError(err); ok {
			if st.Code() == codes.NotFound {
				return nil, fmt.Errorf("%w: %v", ErrSessionNotFound, err)
			}
		}
		return nil, err
	}

	return &ConversationReplayClient{
		stream: stream,
		direction: FlowDirectionEither,
	}, nil
}
