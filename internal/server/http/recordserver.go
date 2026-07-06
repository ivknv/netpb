package http

import (
	"context"
	"encoding/json"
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
)

type recordServer struct {
	playbookDirectoryPath string
	mutex                 sync.Mutex

	recordSessions map[int64]*record.RecordSession
	lastSessionID  int64
}

var _ recordapi.StrictServerInterface = (*recordServer)(nil)

// Default maximum size of a single chunk's data in bytes. Used when no
// explicit chunk size is configured.
const defaultChunkSize int = 32 * 1024

func newRecordServer(playbookDirectoryPath string) *recordServer {
	return &recordServer{
		playbookDirectoryPath: playbookDirectoryPath,
		recordSessions:        make(map[int64]*record.RecordSession),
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

	return recordapi.StartRecordSession201JSONResponse{SessionId: sessionID}, nil
}

func (s *recordServer) CancelRecordSession(
	ctx context.Context,
	req recordapi.CancelRecordSessionRequestObject,
) (recordapi.CancelRecordSessionResponseObject, error) {
	session := s.getSession(req.SessionId)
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

	s.deleteSession(req.SessionId)

	return recordapi.CancelRecordSession204Response{}, nil
}

func (s *recordServer) SavePlaybook(
	ctx context.Context,
	req recordapi.SavePlaybookRequestObject,
) (recordapi.SavePlaybookResponseObject, error) {
	session := s.getSession(req.SessionId)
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

	s.deleteSession(req.SessionId)

	return recordapi.SavePlaybook204Response{}, nil
}

func (s *recordServer) StartConversation(
	ctx context.Context,
	req recordapi.StartConversationRequestObject,
) (recordapi.StartConversationResponseObject, error) {
	session := s.getSession(req.SessionId)
	if session == nil {
		return recordapi.StartConversation404JSONResponse{
			Code:    commonapi.SessionNotFound,
			Message: "No active recording session found with the requested ID",
		}, nil
	}

	var label string
	if req.Params.Label != nil {
		label = *req.Params.Label
	}

	conversation := session.StartNewConversation(label)

	return recordapi.StartConversation201JSONResponse{ConversationId: conversation.ID()}, nil
}

func (s *recordServer) FinalizeConversation(
	ctx context.Context,
	req recordapi.FinalizeConversationRequestObject,
) (recordapi.FinalizeConversationResponseObject, error) {
	session := s.getSession(req.SessionId)
	if session == nil {
		return recordapi.FinalizeConversation404JSONResponse{
			Code:    commonapi.SessionNotFound,
			Message: "No active recording session found with the requested ID",
		}, nil
	}

	conversation := session.GetConversation(req.ConversationId)
	if conversation == nil {
		return recordapi.FinalizeConversation404JSONResponse{
			Code:    commonapi.ConversationNotFound,
			Message: "No active conversation found with the requested ID",
		}, nil
	}

	err := conversation.Finalize()
	if err != nil {
		if record.IsRecordError(err) {
			return recordapi.FinalizeConversation409JSONResponse(convertRecordError(err)), nil	
		}

		return nil, err
	}

	return recordapi.FinalizeConversation204Response{}, nil
}

func (s *recordServer) StartFlow(
	ctx context.Context,
	req recordapi.StartFlowRequestObject,
) (recordapi.StartFlowResponseObject, error) {
	session := s.getSession(req.SessionId)
	if session == nil {
		return recordapi.StartFlow404JSONResponse{
			Code:    commonapi.SessionNotFound,
			Message: "No active recording session found with the requested ID",
		}, nil
	}

	conversation := session.GetConversation(req.ConversationId)
	if conversation == nil {
		return recordapi.StartFlow404JSONResponse{
			Code:    commonapi.ConversationNotFound,
			Message: "No active conversation found with the requested ID",
		}, nil
	}

	info, err := json.Marshal(req.Body)
	if err != nil {
		return nil, err
	}

	flow, err := conversation.StartNewFlow(req.Params.Sender, req.Params.Receiver, string(info))
	if err != nil {
		if record.IsRecordError(err) {
			return recordapi.StartFlow409JSONResponse(convertRecordError(err)), nil
		}

		return nil, err
	}

	return recordapi.StartFlow201JSONResponse{FlowId: flow.Headers().FlowID}, nil
}

func (s *recordServer) PutFlow(
	ctx context.Context,
	req recordapi.PutFlowRequestObject,
) (recordapi.PutFlowResponseObject, error) {
	session := s.getSession(req.SessionId)
	if session == nil {
		return recordapi.PutFlow404JSONResponse{
			Code:    commonapi.SessionNotFound,
			Message: "No active recording session found with the requested ID",
		}, nil
	}

	conversation := session.GetConversation(req.ConversationId)
	if conversation == nil {
		return recordapi.PutFlow404JSONResponse{
			Code:    commonapi.ConversationNotFound,
			Message: "No active conversation found with the requested ID",
		}, nil
	}

	flow := conversation.GetFlow(req.FlowId)
	if flow == nil {
		return recordapi.PutFlow404JSONResponse{
			Code:    commonapi.FlowNotFound,
			Message: "No active flow found with the requested ID",
		}, nil
	}
	defer func() { _ = flow.Close() }()

	alreadyRecorded := flow.IsRecorded()
	if alreadyRecorded {
		if err := flow.Clear(); err != nil {
			if record.IsRecordError(err) {
				return recordapi.PutFlow409JSONResponse(convertRecordError(err)), nil
			}

			return nil, err
		}
	}

	_, err := io.Copy(flow, req.Body)
	if err != nil {
		if record.IsRecordError(err) {
			return recordapi.PutFlow409JSONResponse(convertRecordError(err)), nil
		}

		return nil, err
	}

	if err := flow.Close(); err != nil {
		if record.IsRecordError(err) {
			return recordapi.PutFlow409JSONResponse(convertRecordError(err)), nil
		}

		return nil, err
	}

	if alreadyRecorded {
		return recordapi.PutFlow204Response{}, nil
	} else {
		return recordapi.PutFlow201Response{}, nil
	}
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

func convertRecordError(err error) commonapi.Error {
	var code commonapi.ErrorCode
	switch {
	case errors.Is(err, record.ErrConflict):
		code = commonapi.ConflictError
	case errors.Is(err, record.ErrUnfinishedFlow):
		code = commonapi.UnfinishedFlowError
	case errors.Is(err, record.ErrUnfinishedConversations):
		code = commonapi.UnfinishedConversationsError
	case errors.Is(err, record.ErrFlowIsFinalized):
		code = commonapi.FlowIsFinalizedError
	default:
		code = commonapi.RecordingFailed
	}

	return commonapi.Error{Code: code, Message: err.Error()}
}
