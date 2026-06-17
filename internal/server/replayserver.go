package server

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/url"
	"path"
	"strings"
	"sync"

	"github.com/ivknv/netpb/internal/replay"
	replaypb "github.com/ivknv/netpb/pkg/api/replay/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	emptypb "google.golang.org/protobuf/types/known/emptypb"
)

type replayServer struct {
	replaypb.UnimplementedReplayServiceServer

	sessionDirectoryPath string
	mutex                sync.Mutex
	replaySessions       map[int64]*replay.ReplaySession
	lastSessionID        int64
	logger               *slog.Logger
}

func newReplayServer(sessionDirectoryPath string, logger *slog.Logger) *replayServer {
	return &replayServer{
		sessionDirectoryPath: sessionDirectoryPath,
		replaySessions:       make(map[int64]*replay.ReplaySession),
		logger:               logger,
	}
}

func (s *replayServer) Close() error {
	s.mutex.Lock()
	defer s.mutex.Unlock()

	var firstErr error
	for sessionID, session := range s.replaySessions {
		err := session.Close()
		if firstErr == nil && err != nil {
			firstErr = err
		}

		delete(s.replaySessions, sessionID)
	}

	return firstErr
}

func (s *replayServer) Start(ctx context.Context, req *replaypb.StartRequest) (*replaypb.StartResponse, error) {
	if len(req.SessionName) == 0 ||
		strings.Contains(req.SessionName, "/") ||
		strings.Contains(req.SessionName, "\\") ||
		req.SessionName == ".." ||
		req.SessionName == "." {
		return nil, status.Error(codes.InvalidArgument, "Invalid session filename")
	}

	dbPath := path.Join(s.sessionDirectoryPath, req.SessionName)
	dbUri := fmt.Sprintf("file:%s?mode=ro", url.QueryEscape(dbPath))

	sessionID := s.reserveSessionID()

	session, err := replay.OpenReplaySession(
		context.Background(),
		dbUri,
		replay.ReplaySessionConfig{
			StallTimeout: req.StallTimeout.AsDuration(),
			Logger:       s.logger.With("SessionID", sessionID),
		},
	)
	if err != nil {
		return nil, err
	}

	s.addSession(sessionID, session)

	return &replaypb.StartResponse{SessionId: sessionID}, nil
}

func (s *replayServer) Cancel(ctx context.Context, req *replaypb.CancelRequest) (*emptypb.Empty, error) {
	session := s.getSession(req.SessionId)
	if session == nil {
		return nil, status.Error(codes.NotFound, "No active replay session found with the requested ID")
	}

	if err := session.Close(); err != nil {
		return nil, err
	}

	s.deleteSession(req.SessionId)

	return &emptypb.Empty{}, nil
}

func (s *replayServer) End(ctx context.Context, req *replaypb.EndRequest) (*emptypb.Empty, error) {
	session := s.getSession(req.SessionId)
	if session == nil {
		return nil, status.Error(codes.NotFound, "No active replay session found with the requested ID")
	}

	if !session.IsDone() {
		return nil, status.Error(codes.FailedPrecondition, "Session is not done yet")
	}

	if err := session.Close(); err != nil {
		return nil, err
	}

	s.deleteSession(req.SessionId)

	return &emptypb.Empty{}, nil
}

func (s *replayServer) ReplayConversation(stream replaypb.ReplayService_ReplayConversationServer) error {
	// Read the headers message first
	firstMessage, err := stream.Recv()
	if err == io.EOF {
		return status.Error(codes.InvalidArgument, "First message must be HeadersCommand")
	} else if err != nil {
		return err
	}

	var sessionID int64
	var clientRole string
	var serverRole string

	switch cmd := firstMessage.Command.(type) {
	case *replaypb.ReplayCommand_Headers:
		sessionID = cmd.Headers.SessionId
		clientRole = cmd.Headers.ClientRole
		serverRole = cmd.Headers.ServerRole
	default:
		return status.Error(codes.InvalidArgument, "First message must be HeadersCommand")
	}

	session := s.getSession(sessionID)
	if session == nil {
		return status.Error(codes.NotFound, "No active replay session found with the requested ID")
	}

	err = stream.Send(&replaypb.ReplayResponse{
		NextFlowDirection: replaypb.FlowDirection_FLOW_DIRECTION_UNSPECIFIED,
	})
	if err != nil {
		return err
	}

	conversation := session.BeginConversation(clientRole, serverRole)
	defer conversation.Close()

	// The second message must establish the direction of the first flow in the
	// conversation. This affects how we identify the replayed conversation's ID.
	secondMessage, err := stream.Recv()
	if err == io.EOF {
		return nil
	} else if err != nil {
		return err
	}

	switch secondMessage.Command.(type) {
	case *replaypb.ReplayCommand_SendFlow:
		if err := conversation.BeginSend(); err != nil {
			session.Cancel(err)

			if replay.IsReplayError(err) {
				return status.Error(codes.FailedPrecondition, err.Error())
			}

			return err
		}
	case *replaypb.ReplayCommand_ReceiveFlow:
		if err := conversation.BeginRecv(); err != nil {
			if errors.Is(err, replay.ErrNoMatchingFlow) {
				// We explicitly don't want the session to fail here.
				// gRPC client that starts receive-flows (e.g. when replaying
				// client traffic for a server under test) doesn't know when
				// it should stop listening for more requests, it relies on the
				// gRPC server to tell it when to stop. This error code does
				// just that.
				return status.Error(codes.NotFound, err.Error())
			} else if errors.Is(err, context.Canceled) && session.IsDone() {
				// Same situation as above. This happens when the replay
				// session is done. Session's context will get canceled with no
				// error, leading to a context.Canceled error instead of
				// [replay.ErrNoMatchingFlow].
				return status.Error(codes.NotFound, replay.ErrNoMatchingFlow.Error())
			}

			session.Cancel(err)

			if replay.IsReplayError(err) {
				return status.Error(codes.FailedPrecondition, err.Error())
			}

			return err
		}
	default:
		err := status.Error(
			codes.InvalidArgument,
			"Expected either SendFlowCommand or ReceiveFlowCommand as second message",
		)
		session.Cancel(err)

		return err
	}

	for !conversation.IsOver() {
		if conversation.Direction() == replay.ConversationReplayDirectionSend {
			if err := s.handleReplaySendFlow(stream, conversation); err != nil {
				session.Cancel(err)

				if replay.IsReplayError(err) {
					return status.Error(codes.FailedPrecondition, err.Error())
				}

				return err
			}
		} else if conversation.Direction() == replay.ConversationReplayDirectionRecv {
			if err := s.handleReplayRecvFlow(stream, conversation); err != nil {
				session.Cancel(err)

				if replay.IsReplayError(err) {
					return status.Error(codes.FailedPrecondition, err.Error())
				}

				return err
			}
		} else {
			err := status.Error(
				codes.FailedPrecondition,
				"Invalid conversation state: expecting neither send nor receive flows",
			)
			session.Cancel(err)

			return err
		}
	}

	return nil
}

func (s *replayServer) handleReplaySendFlow(
	stream replaypb.ReplayService_ReplayConversationServer,
	conversation *replay.ConversationReplay,
) error {
	err := stream.Send(&replaypb.ReplayResponse{
		NextFlowDirection: replaypb.FlowDirection_FLOW_DIRECTION_SEND,
	})
	if err != nil {
		return err
	}

	for {
		command, err := stream.Recv()
		if err != nil {
			if err == io.EOF {
				return status.Error(
					codes.FailedPrecondition,
					"Unexpected end of stream, expected the client to send chunks",
				)
			}

			return err
		}

		switch cmd := command.Command.(type) {
		case *replaypb.ReplayCommand_SendChunk:
			if _, err := conversation.Write(cmd.SendChunk.Chunk); err != nil {
				return err
			}

			if cmd.SendChunk.Eof {
				if err := conversation.FinalizeWrite(); err != nil {
					return err
				}

				return nil
			}
		default:
			return status.Error(codes.InvalidArgument, "Unexpected message")
		}
	}
}

func (s *replayServer) handleReplayRecvFlow(
	stream replaypb.ReplayService_ReplayConversationServer,
	conversation *replay.ConversationReplay,
) error {
	err := stream.Send(&replaypb.ReplayResponse{
		NextFlowDirection: replaypb.FlowDirection_FLOW_DIRECTION_RECV,
	})
	if err != nil {
		return err
	}

	msgChunkSize := 8 * 1024
	buf := make([]byte, msgChunkSize)

	for {
		n, err := conversation.Read(buf)
		if err != nil && err != io.EOF {
			return err
		}

		eof := (err == io.EOF)

		err = stream.Send(&replaypb.ReplayResponse{
			Chunk:             buf[:n],
			Eof:               eof,
		})
		if err != nil {
			return err
		}

		if eof {
			break
		}
	}

	return nil
}

func (s *replayServer) addSession(sessionID int64, session *replay.ReplaySession) {
	s.mutex.Lock()
	defer s.mutex.Unlock()

	s.replaySessions[sessionID] = session
}

func (s *replayServer) reserveSessionID() int64 {
	s.mutex.Lock()
	defer s.mutex.Unlock()

	s.lastSessionID++

	return s.lastSessionID
}

func (s *replayServer) getSession(sessionID int64) *replay.ReplaySession {
	s.mutex.Lock()
	defer s.mutex.Unlock()

	if session, ok := s.replaySessions[sessionID]; ok {
		return session
	}

	return nil
}

func (s *replayServer) deleteSession(sessionID int64) {
	s.mutex.Lock()
	defer s.mutex.Unlock()

	delete(s.replaySessions, sessionID)
}
