package http

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/url"
	"path"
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
		err := session.Close()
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
	if errObj := validatePlaybookName(req.Params.PlaybookName); errObj != nil {
		return recordapi.StartRecordSession400JSONResponse(*errObj), nil
	}

	dbPath := path.Join(s.playbookDirectoryPath, req.Params.PlaybookName)
	dbUri := fmt.Sprintf("file:%s?mode=rwc&_pragma=journal_mode(WAL)&_pragma=synchronous(normal)", url.QueryEscape(dbPath))

	chunkSize := defaultChunkSize
	if req.Params.ChunkSize != nil && *req.Params.ChunkSize > 0 {
		chunkSize = int(*req.Params.ChunkSize)
	}

	output, err := record.NewSQLiteRecordOutput(ctx, dbUri, chunkSize)
	if err != nil {
		if errors.Is(err, record.ErrCannotCreatePlaybook) {
			return recordapi.StartRecordSession409JSONResponse{
				Code:    commonapi.ErrCannotCreatePlaybook,
				Message: fmt.Sprintf("Cannot create playbook %v", req.Params.PlaybookName),
			}, nil
		}

		return nil, err
	}

	sessionID := s.addSession(record.NewRecordSession(output))
	return recordapi.StartRecordSession201JSONResponse{SessionId: int64(sessionID)}, nil
}

func (s *recordServer) CancelRecordSession(
	ctx context.Context,
	req recordapi.CancelRecordSessionRequestObject,
) (recordapi.CancelRecordSessionResponseObject, error) {
	session := s.getSession(types.RecordSessionID(req.SessionId))
	if session == nil {
		return recordapi.CancelRecordSession404JSONResponse{
			Code:    commonapi.ErrSessionNotFound,
			Message: "No active recording session found with the requested ID",
		}, nil
	}

	err := session.Close()
	s.deleteSession(types.RecordSessionID(req.SessionId))
	if err != nil {
		return nil, err
	}

	return recordapi.CancelRecordSession204Response{}, nil
}

func (s *recordServer) SavePlaybook(
	ctx context.Context,
	req recordapi.SavePlaybookRequestObject,
) (recordapi.SavePlaybookResponseObject, error) {
	session := s.getSession(types.RecordSessionID(req.SessionId))
	if session == nil {
		return recordapi.SavePlaybook404JSONResponse{
			Code:    commonapi.ErrSessionNotFound,
			Message: "No active recording session found with the requested ID",
		}, nil
	}

	if err := session.Save(); err != nil {
		if record.IsRecordError(err) {
			return recordapi.SavePlaybook409JSONResponse(convertRecordError(err)), nil
		}

		return nil, err
	}

	err := session.Close()
	s.deleteSession(types.RecordSessionID(req.SessionId))
	if err != nil {
		return nil, err
	}

	return recordapi.SavePlaybook204Response{}, nil
}

func (s *recordServer) StartConversation(
	ctx context.Context,
	req recordapi.StartConversationRequestObject,
) (recordapi.StartConversationResponseObject, error) {
	session := s.getSession(types.RecordSessionID(req.SessionId))
	if session == nil {
		return recordapi.StartConversation404JSONResponse{
			Code:    commonapi.ErrSessionNotFound,
			Message: "No active recording session found with the requested ID",
		}, nil
	}

	conversation := session.StartNewConversation()
	return recordapi.StartConversation201JSONResponse{ConversationId: int64(conversation.ID())}, nil
}

func (s *recordServer) RecordMessage(
	ctx context.Context,
	req recordapi.RecordMessageRequestObject,
) (recordapi.RecordMessageResponseObject, error) {
	if errObj := validatePeerName(req.Params.Sender); errObj != nil {
		return recordapi.RecordMessage400JSONResponse(*errObj), nil
	}

	if errObj := validatePeerName(req.Params.Receiver); errObj != nil {
		return recordapi.RecordMessage400JSONResponse(*errObj), nil
	}

	session := s.getSession(types.RecordSessionID(req.SessionId))
	if session == nil {
		return recordapi.RecordMessage404JSONResponse{
			Code:    commonapi.ErrSessionNotFound,
			Message: "No active recording session found with the requested ID",
		}, nil
	}

	conversation := session.GetConversation(types.ConversationID(req.ConversationId))
	if conversation == nil {
		return recordapi.RecordMessage404JSONResponse{
			Code:    commonapi.ErrConversationNotFound,
			Message: "No active conversation found with the requested ID",
		}, nil
	}

	handleError := func(err error) (recordapi.RecordMessageResponseObject, error) {
		if record.IsRecordError(err) {
			return recordapi.RecordMessage409JSONResponse(convertRecordError(err)), nil
		}

		return nil, err
	}

	stream := conversation.GetStream(types.Slot(req.Slot))
	if stream == nil {
		var err error
		stream, err = conversation.StartNewStream(types.Slot(req.Slot))
		if err != nil {
			return handleError(err)
		}
	}

	var endOfStream bool
	var endOfConversation bool

	if req.Params.EndOfStream != nil {
		endOfStream = *req.Params.EndOfStream
	}

	if req.Params.EndOfConversation != nil {
		endOfConversation = *req.Params.EndOfConversation
	}

	writer, err := stream.StartNewMessage(
		ctx,
		types.Sender(req.Params.Sender),
		types.Receiver(req.Params.Receiver),
		endOfStream,
		endOfConversation,
	)
	if err != nil {
		return handleError(err)
	}

	defer func() { _ = writer.Close() }()

	_, err = io.Copy(writer, req.Body)
	if err != nil {
		return handleError(err)
	}

	if err := writer.Close(); err != nil {
		return handleError(err)
	}

	if endOfStream {
		if err := stream.Finalize(); err != nil {
			return handleError(err)
		}
	}

	if endOfConversation {
		if err := conversation.Finalize(); err != nil {
			return handleError(err)
		}
	}

	return recordapi.RecordMessage201Response{}, nil
}

func (s *recordServer) DiscardRecordedConversation(
	ctx context.Context,
	req recordapi.DiscardRecordedConversationRequestObject,
) (recordapi.DiscardRecordedConversationResponseObject, error) {
	session := s.getSession(types.RecordSessionID(req.SessionId))
	if session == nil {
		return recordapi.DiscardRecordedConversation404JSONResponse{
			Code:    commonapi.ErrSessionNotFound,
			Message: "No active recording session found with the requested ID",
		}, nil
	}

	conversation := session.GetConversation(types.ConversationID(req.ConversationId))
	if conversation == nil {
		return recordapi.DiscardRecordedConversation404JSONResponse{
			Code:    commonapi.ErrConversationNotFound,
			Message: "No active conversation found with the requested ID",
		}, nil
	}

	if err := conversation.Discard(); err != nil {
		return recordapi.DiscardRecordedConversation409JSONResponse(convertRecordError(err)), nil
	}

	return recordapi.DiscardRecordedConversation204Response{}, nil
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
		code = commonapi.ErrConflict
	case errors.Is(err, record.ErrUnfinishedMessage):
		code = commonapi.ErrUnfinishedMessage
	case errors.Is(err, record.ErrUnfinishedConversations):
		code = commonapi.ErrUnfinishedConversations
	case errors.Is(err, record.ErrUnfinishedStreams):
		code = commonapi.ErrUnfinishedStreams
	case errors.Is(err, record.ErrStreamFinalized):
		code = commonapi.ErrStreamFinalized
	case errors.Is(err, record.ErrConversationFinalized):
		code = commonapi.ErrConversationFinalized
	case errors.Is(err, record.ErrConversationNotEmpty):
		code = commonapi.ErrConversationNotEmpty
	default:
		code = commonapi.ErrFailed
	}

	return commonapi.Error{Code: code, Message: err.Error()}
}
