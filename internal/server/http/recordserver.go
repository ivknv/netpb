package http

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/url"
	"path"
	"strings"
	"sync"

	"github.com/ivknv/netpb/internal/record"
	commonapi "github.com/ivknv/netpb/pkg/api/openapi/common"
	recordapi "github.com/ivknv/netpb/pkg/api/openapi/record/server"
	"github.com/ivknv/netpb/pkg/types"
)

type recordServer struct {
	playbookDirectoryPath string
	mutex                 sync.Mutex

	recordSessions map[types.RecordSessionID]*record.RecordSession
	lastSessionID  types.RecordSessionID
}

var _ recordapi.StrictServerInterface = (*recordServer)(nil)

// Default maximum size of a single chunk's data in bytes. Used when no
// explicit chunk size is configured.
const defaultChunkSize int = 32 * 1024

func newRecordServer(playbookDirectoryPath string) *recordServer {
	return &recordServer{
		playbookDirectoryPath: playbookDirectoryPath,
		recordSessions:        make(map[types.RecordSessionID]*record.RecordSession),
	}
}

func (s *recordServer) Close() error {
	s.mutex.Lock()
	defer s.mutex.Unlock()

	var firstErr error
	for sessionID, session := range s.recordSessions {
		err := session.Rollback()
		if firstErr == nil && err != nil {
			firstErr = err
		}

		delete(s.recordSessions, sessionID)
	}

	return firstErr
}

func (s *recordServer) StartRecordSession(
	ctx context.Context,
	req recordapi.StartRecordSessionRequestObject,
) (recordapi.StartRecordSessionResponseObject, error) {
	if len(req.Params.PlaybookName) == 0 ||
		strings.Contains(req.Params.PlaybookName, "/") ||
		strings.Contains(req.Params.PlaybookName, "\\") ||
		req.Params.PlaybookName == ".." ||
		req.Params.PlaybookName == "." {
		return recordapi.StartRecordSession400JSONResponse{
			Code:    commonapi.InvalidPlaybookFilename,
			Message: "Invalid playbook filename",
		}, nil
	}

	dbPath := path.Join(s.playbookDirectoryPath, req.Params.PlaybookName)
	dbUri := fmt.Sprintf("file:%s?mode=rwc", url.QueryEscape(dbPath))

	chunkSize := defaultChunkSize
	if req.Params.ChunkSize != nil && *req.Params.ChunkSize > 0 {
		chunkSize = int(*req.Params.ChunkSize)
	}

	session, err := record.OpenRecordSession(context.Background(), dbUri, chunkSize)
	if err != nil {
		return nil, err
	}

	sessionID := s.addSession(session)

	return recordapi.StartRecordSession201JSONResponse{SessionId: int64(sessionID)}, nil
}

func (s *recordServer) CancelRecordSession(
	ctx context.Context,
	req recordapi.CancelRecordSessionRequestObject,
) (recordapi.CancelRecordSessionResponseObject, error) {
	session := s.getSession(types.RecordSessionID(req.SessionId))
	if session == nil {
		return recordapi.CancelRecordSession404JSONResponse{
			Code:    commonapi.SessionNotFound,
			Message: "No active recording session found with the requested ID",
		}, nil
	}

	if err := session.Rollback(); err != nil {
		if record.IsRecordError(err) {
			return recordapi.CancelRecordSession409JSONResponse(convertRecordError(err)), nil
		}

		return nil, err
	}

	s.deleteSession(types.RecordSessionID(req.SessionId))

	return recordapi.CancelRecordSession204Response{}, nil
}

func (s *recordServer) SavePlaybook(
	ctx context.Context,
	req recordapi.SavePlaybookRequestObject,
) (recordapi.SavePlaybookResponseObject, error) {
	session := s.getSession(types.RecordSessionID(req.SessionId))
	if session == nil {
		return recordapi.SavePlaybook404JSONResponse{
			Code:    commonapi.SessionNotFound,
			Message: "No active recording session found with the requested ID",
		}, nil
	}

	if err := session.Commit(); err != nil {
		if record.IsRecordError(err) {
			return recordapi.SavePlaybook409JSONResponse(convertRecordError(err)), nil
		}

		return nil, err
	}

	s.deleteSession(types.RecordSessionID(req.SessionId))

	return recordapi.SavePlaybook204Response{}, nil
}

func (s *recordServer) StartConversation(
	ctx context.Context,
	req recordapi.StartConversationRequestObject,
) (recordapi.StartConversationResponseObject, error) {
	session := s.getSession(types.RecordSessionID(req.SessionId))
	if session == nil {
		return recordapi.StartConversation404JSONResponse{
			Code:    commonapi.SessionNotFound,
			Message: "No active recording session found with the requested ID",
		}, nil
	}

	conversation := session.StartNewConversation()

	return recordapi.StartConversation201JSONResponse{ConversationId: int64(conversation.ID())}, nil
}

func (s *recordServer) FinalizeConversation(
	ctx context.Context,
	req recordapi.FinalizeConversationRequestObject,
) (recordapi.FinalizeConversationResponseObject, error) {
	session := s.getSession(types.RecordSessionID(req.SessionId))
	if session == nil {
		return recordapi.FinalizeConversation404JSONResponse{
			Code:    commonapi.SessionNotFound,
			Message: "No active recording session found with the requested ID",
		}, nil
	}

	conversation := session.GetConversation(types.ConversationID(req.ConversationId))
	if conversation == nil {
		return recordapi.FinalizeConversation404JSONResponse{
			Code:    commonapi.ConversationNotFound,
			Message: "No active conversation found with the requested ID",
		}, nil
	}

	if err := conversation.Finalize(); err != nil {
		if record.IsRecordError(err) {
			return recordapi.FinalizeConversation409JSONResponse(convertRecordError(err)), nil
		}

		return nil, err
	}

	return recordapi.FinalizeConversation204Response{}, nil
}

func (s *recordServer) StartStream(
	ctx context.Context,
	req recordapi.StartStreamRequestObject,
) (recordapi.StartStreamResponseObject, error) {
	session := s.getSession(types.RecordSessionID(req.SessionId))
	if session == nil {
		return recordapi.StartStream404JSONResponse{
			Code:    commonapi.SessionNotFound,
			Message: "No active recording session found with the requested ID",
		}, nil
	}

	conversation := session.GetConversation(types.ConversationID(req.ConversationId))
	if conversation == nil {
		return recordapi.StartStream404JSONResponse{
			Code:    commonapi.ConversationNotFound,
			Message: "No active conversation found with the requested ID",
		}, nil
	}

	_, err := conversation.StartNewStream(types.Slot(req.Slot))
	if err != nil {
		if record.IsRecordError(err) {
			return recordapi.StartStream409JSONResponse(convertRecordError(err)), nil
		}

		return nil, err
	}

	return recordapi.StartStream201Response{}, nil
}

func (s *recordServer) FinalizeStream(
	ctx context.Context,
	req recordapi.FinalizeStreamRequestObject,
) (recordapi.FinalizeStreamResponseObject, error) {
	session := s.getSession(types.RecordSessionID(req.SessionId))
	if session == nil {
		return recordapi.FinalizeStream404JSONResponse{
			Code:    commonapi.SessionNotFound,
			Message: "No active recording session found with the requested ID",
		}, nil
	}

	conversation := session.GetConversation(types.ConversationID(req.ConversationId))
	if conversation == nil {
		return recordapi.FinalizeStream404JSONResponse{
			Code:    commonapi.ConversationNotFound,
			Message: "No active conversation found with the requested ID",
		}, nil
	}

	stream := conversation.GetStream(types.Slot(req.Slot))
	if stream == nil {
		return recordapi.FinalizeStream404JSONResponse{
			Code:    commonapi.StreamNotFound,
			Message: "No active stream found with the slot number",
		}, nil
	}

	err := stream.Finalize()
	if err != nil {
		if record.IsRecordError(err) {
			return recordapi.FinalizeStream409JSONResponse(convertRecordError(err)), nil
		}

		return nil, err
	}

	return recordapi.FinalizeStream204Response{}, nil
}

func (s *recordServer) RecordMessage(
	ctx context.Context,
	req recordapi.RecordMessageRequestObject,
) (recordapi.RecordMessageResponseObject, error) {
	session := s.getSession(types.RecordSessionID(req.SessionId))
	if session == nil {
		return recordapi.RecordMessage404JSONResponse{
			Code:    commonapi.SessionNotFound,
			Message: "No active recording session found with the requested ID",
		}, nil
	}

	conversation := session.GetConversation(types.ConversationID(req.ConversationId))
	if conversation == nil {
		return recordapi.RecordMessage404JSONResponse{
			Code:    commonapi.ConversationNotFound,
			Message: "No active conversation found with the requested ID",
		}, nil
	}

	stream := conversation.GetStream(types.Slot(req.Slot))
	if stream == nil {
		return recordapi.RecordMessage404JSONResponse{
			Code:    commonapi.StreamNotFound,
			Message: "No active stream found with the slot number",
		}, nil
	}

	writer, err := stream.StartNewMessage(
		types.Sender(req.Params.Sender),
		types.Receiver(req.Params.Receiver),
	)
	if err != nil {
		if record.IsRecordError(err) {
			return recordapi.RecordMessage409JSONResponse(convertRecordError(err)), nil
		}

		return nil, err
	}

	defer func() { _ = writer.Close() }()

	_, err = io.Copy(writer, req.Body)
	if err != nil {
		if record.IsRecordError(err) {
			return recordapi.RecordMessage409JSONResponse(convertRecordError(err)), nil
		}

		return nil, err
	}

	if err := writer.Close(); err != nil {
		if record.IsRecordError(err) {
			return recordapi.RecordMessage409JSONResponse(convertRecordError(err)), nil
		}

		return nil, err
	}

	return recordapi.RecordMessage201Response{}, nil
}

func (s *recordServer) addSession(session *record.RecordSession) types.RecordSessionID {
	s.mutex.Lock()
	defer s.mutex.Unlock()

	s.lastSessionID++
	s.recordSessions[s.lastSessionID] = session

	return s.lastSessionID
}

func (s *recordServer) getSession(sessionID types.RecordSessionID) *record.RecordSession {
	s.mutex.Lock()
	defer s.mutex.Unlock()

	if session, ok := s.recordSessions[sessionID]; ok {
		return session
	}

	return nil
}

func (s *recordServer) deleteSession(sessionID types.RecordSessionID) {
	s.mutex.Lock()
	defer s.mutex.Unlock()

	delete(s.recordSessions, sessionID)
}

func convertRecordError(err error) commonapi.Error {
	var code commonapi.ErrorCode
	switch {
	case errors.Is(err, record.ErrConflict):
		code = commonapi.ConflictError
	case errors.Is(err, record.ErrUnfinishedMessage):
		code = commonapi.UnfinishedMessageError
	case errors.Is(err, record.ErrUnfinishedConversations):
		code = commonapi.UnfinishedConversationsError
	case errors.Is(err, record.ErrUnfinishedStreams):
		code = commonapi.UnfinishedStreamsError
	case errors.Is(err, record.ErrMessageIsFinalized):
		code = commonapi.MessageIsFinalizedError
	default:
		code = commonapi.RecordingFailed
	}

	return commonapi.Error{Code: code, Message: err.Error()}
}
