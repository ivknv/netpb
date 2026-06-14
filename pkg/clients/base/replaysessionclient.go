package base

import (
	"context"
	"time"

	replaypb "github.com/ivknv/netpb/pkg/api/replay/v1"
	"google.golang.org/grpc"
	durationpb "google.golang.org/protobuf/types/known/durationpb"
)

// High-level client for running replay sessions. It generally mirrors the gRPC
// client for ReplayService but without requiring the use of associated gRPC
// message types.
//
// Each replay session should have its own [ReplaySessionClient] instance.
//
// All methods forward gRPC errors with no changes, if they occur.
type ReplaySessionClient struct {
	client    replaypb.ReplayServiceClient
	sessionID int64
}

// Create a new [ReplaySessionClient] instance. conn is a gRPC client
// connection that will be used to send gRPC requests.
func NewReplaySessionClient(conn *grpc.ClientConn) *ReplaySessionClient {
	client := replaypb.NewReplayServiceClient(conn)

	return &ReplaySessionClient{client: client}
}

// Starts the replay session. sessionName specified the database name that will
// be open for replay (it must exist). stallTimeout specifies the maximum amount
// of time the session is allowed to stall while blocked by the dispatch loop.
// ctx is the context that will be passed to gRPC method calls.
func (client *ReplaySessionClient) Start(
	ctx context.Context,
	sessionName string,
	stallTimeout time.Duration,
) error {
	resp, err := client.client.Start(ctx, &replaypb.StartRequest{
		SessionName:  sessionName,
		StallTimeout: durationpb.New(stallTimeout),
	})
	if err != nil {
		return err
	}

	client.sessionID = resp.SessionId
	return nil
}

// Ends the replay session. If the replay session is not finished, will fail
// with an error. ctx is the context that will be passed to gRPC method
// calls.
func (client *ReplaySessionClient) End(ctx context.Context) error {
	_, err := client.client.End(ctx, &replaypb.EndRequest{SessionId: client.sessionID})
	return err
}

// Cancels the replay session. ctx is the context that will be passed to gRPC
// method calls.
func (client *ReplaySessionClient) Cancel(ctx context.Context) error {
	_, err := client.client.Cancel(ctx, &replaypb.CancelRequest{SessionId: client.sessionID})
	return err
}

// Starts a conversation replay. clientRole and serverRole specify roles of
// client and server respectively. For example, if the [ReplaySessionClient]
// acts on behalf of an HTTP client it's role could be "http-client", while the
// serverRole would be "http-server". The values of these parameters can be
// arbitrary, but they must correspond to sender and receiver values present in
// the replayed session database. ctx is the context that will be passed to
// gRPC method calls.
//
// On success, returns a [ConversationReplayClient] instance, otherwise returns
// the gRPC error unchanged.
func (client *ReplaySessionClient) ReplayConversation(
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

	return &ConversationReplayClient{
		stream: stream,
		direction: FlowDirectionEither,
	}, nil
}
