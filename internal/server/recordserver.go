package server

import (
	"context"
	"fmt"
	"io"
	"net/url"
	"path"
	"strings"
	"sync"

	"github.com/ivknv/netpb/internal/database"
	recordpb "github.com/ivknv/netpb/internal/pb/record/v1"
	"github.com/ivknv/netpb/internal/record"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	emptypb "google.golang.org/protobuf/types/known/emptypb"
)

// Default maximum size of a single chunk's data in bytes. Used when no
// explicit chunk size is configured.
const defaultChunkSize int = 32 * 1024

type recordServer struct {
	recordpb.UnimplementedRecordServiceServer

	sessionDirectoryPath string
	mutex                sync.Mutex
	recordSessions       map[int64]*record.RecordSession
	lastSessionID        int64
}

func newRecordServer(sessionDirectoryPath string) *recordServer {
	return &recordServer{
		sessionDirectoryPath: sessionDirectoryPath,
		recordSessions:       make(map[int64]*record.RecordSession),
	}
}

func (s *recordServer) Start(ctx context.Context, req *recordpb.StartRequest) (*recordpb.StartResponse, error) {
	if len(req.SessionName) == 0 ||
		strings.Contains(req.SessionName, "/") ||
		strings.Contains(req.SessionName, "\\") ||
		req.SessionName == ".." ||
		req.SessionName == "." {
		return nil, status.Error(codes.InvalidArgument, "Invalid session filename")
	}

	dbPath := path.Join(s.sessionDirectoryPath, req.SessionName)
	dbUri := fmt.Sprintf("file:%s?mode=rwc", url.QueryEscape(dbPath))

	chunkSize := defaultChunkSize
	if req.ChunkSize != nil && *req.ChunkSize > 0 {
		chunkSize = int(*req.ChunkSize)
	}

	session, err := record.OpenRecordSession(context.Background(), dbUri, chunkSize)
	if err != nil {
		return nil, err
	}

	sessionID := s.addSession(session)

	return &recordpb.StartResponse{SessionId: sessionID}, nil
}

func (s *recordServer) Save(ctx context.Context, req *recordpb.SaveRequest) (*emptypb.Empty, error) {
	session := s.getSession(req.SessionId)
	if session == nil {
		return nil, status.Error(codes.NotFound, "No active recording session found with the requested ID")
	}

	if err := session.Commit(); err != nil {
		return nil, err
	}

	s.deleteSession(req.SessionId)

	return &emptypb.Empty{}, nil
}

func (s *recordServer) Cancel(ctx context.Context, req *recordpb.CancelRequest) (*emptypb.Empty, error) {
	session := s.getSession(req.SessionId)
	if session == nil {
		return nil, status.Error(codes.NotFound, "No active recording session found with the requested ID")
	}

	if err := session.Rollback(); err != nil {
		return nil, err
	}

	s.deleteSession(req.SessionId)

	return &emptypb.Empty{}, nil
}

func (s *recordServer) NewConversation(
	ctx context.Context,
	req *recordpb.NewConversationRequest,
) (*recordpb.NewConversationResponse, error) {
	session := s.getSession(req.SessionId)
	if session == nil {
		return nil, status.Error(codes.NotFound, "No active recording session found with the requested ID")
	}

	newConversationID := session.NewConversation()

	return &recordpb.NewConversationResponse{ConversationId: newConversationID}, nil
}

func (s *recordServer) EndConversation(
	ctx context.Context,
	req *recordpb.EndConversationRequest,
) (*emptypb.Empty, error) {
	session := s.getSession(req.SessionId)
	if session == nil {
		return nil, status.Error(codes.NotFound, "No active recording session found with the requested ID")
	}

	err := session.EndConversation(req.ConversationId)
	if err != nil {
		return nil, err
	}

	return &emptypb.Empty{}, nil
}

func (s *recordServer) RecordFlow(stream grpc.ClientStreamingServer[recordpb.RecordFlowCommand, emptypb.Empty]) error {
	firstCommand, err := stream.Recv()
	if err != nil {
		return err
	}

	var sessionID int64
	var flowHeaders database.FlowHeaders

	switch cmd := firstCommand.Command.(type) {
	case *recordpb.RecordFlowCommand_Headers:
		sessionID = cmd.Headers.SessionId
		flowHeaders.ConversationID = cmd.Headers.ConversationId
		flowHeaders.Sender = cmd.Headers.Sender
		flowHeaders.Receiver = cmd.Headers.Receiver
		flowHeaders.StartOfConversation = cmd.Headers.StartOfConversation
	default:
		return status.Error(codes.FailedPrecondition, "Expected FlowHeadersCommand as the first message")
	}

	session := s.getSession(sessionID)
	if session == nil {
		return status.Error(codes.NotFound, "No active recording session found with the requested ID")
	}

	flowHeaders.FlowID = session.NewFlow()
	flowWriter := session.MakeFlowWriter(flowHeaders)
	defer flowWriter.Close()

	for {
		command, err := stream.Recv()
		if err == io.EOF {
			err = flowWriter.Flush()
			if err != nil {
				return err
			}

			err = stream.SendAndClose(&emptypb.Empty{})
			if err != nil {
				return err
			}
			break
		}

		if err != nil {
			return err
		}

		switch cmd := command.Command.(type) {
		case *recordpb.RecordFlowCommand_Record:
			_, err = flowWriter.Write(cmd.Record.Chunk)
			if err != nil {
				return err
			}
		default:
			return status.Error(codes.FailedPrecondition, "Expected RecordChunkCommand")
		}
	}

	return nil
}

func (s *recordServer) addSession(session *record.RecordSession) int64 {
	s.mutex.Lock()
	defer s.mutex.Unlock()

	s.lastSessionID++
	s.recordSessions[s.lastSessionID] = session

	return s.lastSessionID
}

func (s *recordServer) getSession(sessionID int64) *record.RecordSession {
	s.mutex.Lock()
	defer s.mutex.Unlock()

	if session, ok := s.recordSessions[sessionID]; ok {
		return session
	}

	return nil
}

func (s *recordServer) deleteSession(sessionID int64) {
	s.mutex.Lock()
	defer s.mutex.Unlock()

	delete(s.recordSessions, sessionID)
}
