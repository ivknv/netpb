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

	recordSessions map[commonapi.SessionKey]*record.RecordSession
}

var _ recordapi.StrictServerInterface = (*recordServer)(nil)

// Default maximum size of a single chunk's data in bytes. Used when no
// explicit chunk size is configured.
const defaultChunkSize int = 32 * 1024

func newRecordServer(playbookDirectoryPath string) *recordServer {
	return &recordServer{
		playbookDirectoryPath: playbookDirectoryPath,
		recordSessions:        make(map[commonapi.SessionKey]*record.RecordSession),
	}
}

func (s *recordServer) Close() error {
	s.mutex.Lock()
	defer s.mutex.Unlock()

	var firstErr error
	for sessionID, session := range s.recordSessions {
		if session != nil {
			err := session.Close()
			if firstErr == nil && err != nil {
				firstErr = err
			}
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

	if errObj := validateSessionKey(req.SessionKey); errObj != nil {
		return recordapi.StartRecordSession400JSONResponse(*errObj), nil
	}

	dbPath := path.Join(s.playbookDirectoryPath, req.Params.PlaybookName)
	dbUri := fmt.Sprintf("file:%s?mode=rwc&_pragma=journal_mode(WAL)&_pragma=synchronous(normal)", url.QueryEscape(dbPath))

	chunkSize := defaultChunkSize
	if req.Params.ChunkSize != nil && *req.Params.ChunkSize > 0 {
		chunkSize = int(*req.Params.ChunkSize)
	}

	if !s.addSession(req.SessionKey, nil) {
		return recordapi.StartRecordSession409JSONResponse{
			Code:    commonapi.ErrSessionExists,
			Message: fmt.Sprintf("Session %q already exists", req.SessionKey),
		}, nil
	}

	var success bool
	defer func() {
		if !success {
			s.deleteSession(req.SessionKey)
		}
	}()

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

	s.setSession(req.SessionKey, record.NewRecordSession(output))
	success = true

	return recordapi.StartRecordSession201Response{}, nil
}

func (s *recordServer) DeleteRecordSession(
	ctx context.Context,
	req recordapi.DeleteRecordSessionRequestObject,
) (recordapi.DeleteRecordSessionResponseObject, error) {
	session, _ := s.getSession(req.SessionKey)
	if session == nil {
		return recordapi.DeleteRecordSession404JSONResponse{
			Code:    commonapi.ErrSessionNotFound,
			Message: "No active recording session found with the requested key",
		}, nil
	}

	err := session.Close()
	s.deleteSession(req.SessionKey)
	if err != nil {
		return nil, err
	}

	return recordapi.DeleteRecordSession204Response{}, nil
}

func (s *recordServer) SavePlaybook(
	ctx context.Context,
	req recordapi.SavePlaybookRequestObject,
) (recordapi.SavePlaybookResponseObject, error) {
	session, _ := s.getSession(req.SessionKey)
	if session == nil {
		return recordapi.SavePlaybook404JSONResponse{
			Code:    commonapi.ErrSessionNotFound,
			Message: "No active recording session found with the requested key",
		}, nil
	}

	if err := session.Save(); err != nil {
		if record.IsRecordError(err) {
			return recordapi.SavePlaybook409JSONResponse(convertRecordError(err)), nil
		}

		return nil, err
	}

	err := session.Close()
	s.deleteSession(req.SessionKey)
	if err != nil {
		return nil, err
	}

	return recordapi.SavePlaybook204Response{}, nil
}

func (s *recordServer) StartConversation(
	ctx context.Context,
	req recordapi.StartConversationRequestObject,
) (recordapi.StartConversationResponseObject, error) {
	session, _ := s.getSession(req.SessionKey)
	if session == nil {
		return recordapi.StartConversation404JSONResponse{
			Code:    commonapi.ErrSessionNotFound,
			Message: "No active recording session found with the requested key",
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

	session, _ := s.getSession(req.SessionKey)
	if session == nil {
		return recordapi.RecordMessage404JSONResponse{
			Code:    commonapi.ErrSessionNotFound,
			Message: "No active recording session found with the requested key",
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
	session, _ := s.getSession(req.SessionKey)
	if session == nil {
		return recordapi.DiscardRecordedConversation404JSONResponse{
			Code:    commonapi.ErrSessionNotFound,
			Message: "No active recording session found with the requested key",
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

func (s *recordServer) addSession(key commonapi.SessionKey, session *record.RecordSession) bool {
	s.mutex.Lock()
	defer s.mutex.Unlock()

	if _, ok := s.recordSessions[key]; ok {
		return false
	}

	s.recordSessions[key] = session
	return true
}

func (s *recordServer) setSession(key commonapi.SessionKey, session *record.RecordSession) {
	s.mutex.Lock()
	defer s.mutex.Unlock()

	s.recordSessions[key] = session
}

func (s *recordServer) getSession(key commonapi.SessionKey) (*record.RecordSession, bool) {
	s.mutex.Lock()
	defer s.mutex.Unlock()

	session, ok := s.recordSessions[key]
	return session, ok
}

func (s *recordServer) deleteSession(key commonapi.SessionKey) {
	s.mutex.Lock()
	defer s.mutex.Unlock()

	delete(s.recordSessions, key)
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
