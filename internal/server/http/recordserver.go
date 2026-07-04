package http

import (
	"context"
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

	newConversationID := session.NewConversation()

	return recordapi.StartConversation201JSONResponse{ConversationId: newConversationID}, nil
}

func (s *recordServer) EndConversation(
	ctx context.Context,
	req recordapi.EndConversationRequestObject,
) (recordapi.EndConversationResponseObject, error) {
	session := s.getSession(req.SessionId)
	if session == nil {
		return recordapi.EndConversation404JSONResponse{
			Code:    commonapi.SessionNotFound,
			Message: "No active recording session found with the requested ID",
		}, nil
	}

	err := session.EndConversation(req.ConversationId)
	if err != nil {
		return nil, err
	}

	return recordapi.EndConversation204Response{}, nil
}

func (s *recordServer) RecordFlow(
	ctx context.Context,
	req recordapi.RecordFlowRequestObject,
) (recordapi.RecordFlowResponseObject, error) {
	session := s.getSession(req.SessionId)
	if session == nil {
		return recordapi.RecordFlow404JSONResponse{
			Code:    commonapi.SessionNotFound,
			Message: "No active recording session found with the requested ID",
		}, nil
	}

	// TODO: get Label and Info from the request parameters
	flowHeaders := record.FlowHeaders{
		ConversationID: req.ConversationId,
		Sender:         req.Params.Sender,
		Receiver:       req.Params.Receiver,
		Label:          "",
		Info:           "",
	}

	if req.Params.StartOfConversation != nil {
		flowHeaders.StartOfConversation = *req.Params.StartOfConversation
	}

	flowHeaders.FlowID = session.NewFlow()
	flowWriter := session.MakeFlowWriter(flowHeaders)
	defer func() { _ = flowWriter.Close() }()

	buf := make([]byte, 8*1024)
	for {
		n, err := req.Body.Read(buf)
		if n > 0 {
			_, err := flowWriter.Write(buf[:n])
			if err != nil {
				return nil, err
			}
		}

		if err == io.EOF {
			if err := flowWriter.Flush(); err != nil {
				return nil, err
			}

			break
		} else if err != nil {
			return nil, err
		}
	}

	return recordapi.RecordFlow204Response{}, nil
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
