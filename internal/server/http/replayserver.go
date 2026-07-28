package http

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"path"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/ivknv/netpb/internal/replay"
	commonapi "github.com/ivknv/netpb/pkg/api/openapi/common"
	replayapi "github.com/ivknv/netpb/pkg/api/openapi/replay/server"
	"github.com/ivknv/netpb/pkg/database"
	"github.com/ivknv/netpb/pkg/types"
)

type replayServer struct {
	playbookDirectoryPath string
	mutex                 sync.Mutex
	replaySessions        map[types.ReplaySessionID]*replay.ReplaySession
	lastSessionID         types.ReplaySessionID
	logger                *slog.Logger
}

var _ replayapi.StrictServerInterface = (*replayServer)(nil)

func newReplayServer(playbookDirectoryPath string, logger *slog.Logger) *replayServer {
	return &replayServer{
		playbookDirectoryPath: playbookDirectoryPath,
		replaySessions:        make(map[types.ReplaySessionID]*replay.ReplaySession),
		logger:                logger,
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

func (s *replayServer) StartReplaySession(
	ctx context.Context,
	req replayapi.StartReplaySessionRequestObject,
) (replayapi.StartReplaySessionResponseObject, error) {
	if len(req.Params.PlaybookName) == 0 ||
		strings.Contains(req.Params.PlaybookName, "/") ||
		strings.Contains(req.Params.PlaybookName, "\\") ||
		req.Params.PlaybookName == ".." ||
		req.Params.PlaybookName == "." {
		return replayapi.StartReplaySession400JSONResponse{
			Code:    commonapi.InvalidPlaybookFilename,
			Message: "Invalid playbook filename",
		}, nil
	}

	dbPath := path.Join(s.playbookDirectoryPath, req.Params.PlaybookName)
	dbUri := fmt.Sprintf("file:%s?mode=ro", url.QueryEscape(dbPath))

	sessionID := s.reserveSessionID()

	var stallTimeout time.Duration
	if req.Params.StallTimeoutMs != nil {
		stallTimeout = time.Millisecond * time.Duration(*req.Params.StallTimeoutMs)
	}

	session, err := replay.OpenReplaySession(
		context.Background(),
		dbUri,
		replay.ReplaySessionConfig{
			StallTimeout: stallTimeout,
			Logger:       s.logger.With("SessionID", sessionID),
		},
	)
	if errors.Is(err, database.ErrCannotOpen) {
		return replayapi.StartReplaySession404JSONResponse{
			Code:    commonapi.CannotOpenPlaybook,
			Message: err.Error(),
		}, nil
	} else if err != nil {
		return nil, err
	}

	s.addSession(types.ReplaySessionID(sessionID), session)

	return replayapi.StartReplaySession201JSONResponse{SessionId: int64(sessionID)}, nil
}

func (s *replayServer) EndReplaySession(
	ctx context.Context,
	req replayapi.EndReplaySessionRequestObject,
) (replayapi.EndReplaySessionResponseObject, error) {
	session := s.getSession(types.ReplaySessionID(req.SessionId))
	if session == nil {
		return replayapi.EndReplaySession404JSONResponse{
			Code:    commonapi.SessionNotFound,
			Message: "No active replay session found with the requested ID",
		}, nil
	}

	if !session.IsDone() {
		return replayapi.EndReplaySession409JSONResponse{
			Code:    commonapi.SessionNotDone,
			Message: "Session is not done yet",
		}, nil
	}

	if err := session.Close(); err != nil {
		return nil, err
	}

	s.deleteSession(types.ReplaySessionID(req.SessionId))

	return replayapi.EndReplaySession204Response{}, nil
}

func (s *replayServer) CancelReplaySession(
	ctx context.Context,
	req replayapi.CancelReplaySessionRequestObject,
) (replayapi.CancelReplaySessionResponseObject, error) {
	session := s.getSession(types.ReplaySessionID(req.SessionId))
	if session == nil {
		return replayapi.CancelReplaySession404JSONResponse{
			Code:    commonapi.SessionNotFound,
			Message: "No active replay session found with the requested ID",
		}, nil
	}

	session.Cancel(fmt.Errorf("%w: replay session explicitly cancelled through REST API", replay.ErrCanceled))

	if err := session.Close(); err != nil {
		return nil, err
	}

	s.deleteSession(types.ReplaySessionID(req.SessionId))

	return replayapi.CancelReplaySession204Response{}, nil
}

func (s *replayServer) GetReplaySessionStatus(
	ctx context.Context,
	req replayapi.GetReplaySessionStatusRequestObject,
) (replayapi.GetReplaySessionStatusResponseObject, error) {
	session := s.getSession(types.ReplaySessionID(req.SessionId))
	if session == nil {
		return replayapi.GetReplaySessionStatus404JSONResponse{
			Code:    commonapi.SessionNotFound,
			Message: "No active replay session found with the requested ID",
		}, nil
	}

	if session.IsDone() {
		return replayapi.GetReplaySessionStatus200JSONResponse{
			Status:         replayapi.Success,
			SequenceNumber: int64(session.SequenceNumber()),
			ChunkSize:      int64(session.ChunkSize()),
			StallTimeoutMs: session.StallTimeout().Milliseconds(),
		}, nil
	} else if session.Context().Err() != nil {
		errorObj := convertReplayError(context.Cause(session.Context()))

		return replayapi.GetReplaySessionStatus200JSONResponse{
			Status:         replayapi.Failed,
			Error:          &errorObj,
			SequenceNumber: int64(session.SequenceNumber()),
			ChunkSize:      int64(session.ChunkSize()),
			StallTimeoutMs: session.StallTimeout().Milliseconds(),
		}, nil
	}

	return replayapi.GetReplaySessionStatus200JSONResponse{
		Status:         replayapi.InProgress,
		SequenceNumber: int64(session.SequenceNumber()),
		ChunkSize:      int64(session.ChunkSize()),
		StallTimeoutMs: session.StallTimeout().Milliseconds(),
	}, nil
}

func (s *replayServer) ReplayStream(
	ctx context.Context,
	req replayapi.ReplayStreamRequestObject,
) (replayapi.ReplayStreamResponseObject, error) {
	session := s.getSession(types.ReplaySessionID(req.SessionId))
	if session == nil {
		return replayapi.ReplayStream404JSONResponse{
			Code:    commonapi.SessionNotFound,
			Message: "No active replay session found with the requested ID",
		}, nil
	}

	var err error
	var streamReplay *replay.StreamReplay

	handleError := func(err error) (replayapi.ReplayStreamResponseObject, error) {
		var closeErr error
		if streamReplay != nil {
			closeErr = streamReplay.Close()
		}

		requireMatch := true
		if req.Params.RequireMatch != nil {
			requireMatch = *req.Params.RequireMatch
		}

		if !requireMatch {
			if errors.Is(err, replay.ErrNoMatchingStream) ||
				(errors.Is(err, context.Canceled) && session.IsDone()) {
				if closeErr != nil {
					session.Cancel(closeErr)
					return nil, closeErr
				}

				return replayapi.ReplayStream204Response{}, nil
			}
		}

		session.Cancel(err)

		if replay.IsReplayError(err) {
			return replayapi.ReplayStream409JSONResponse(convertReplayError(err)), nil
		}

		return nil, err
	}

	streamReplay, err = session.BeginStream(
		types.AgentRole(req.Params.AgentRole),
		types.ServerRole(req.Params.ServerRole),
	)
	if err != nil {
		return handleError(err)
	}

	switch req.Params.InitialDirection {
	case replayapi.Receive:
		if err := streamReplay.BeginRecv(); err != nil {
			return handleError(err)
		}
	case replayapi.Send:
		if err := streamReplay.BeginSend(); err != nil {
			return handleError(err)
		}
	case replayapi.Any:
		if err := streamReplay.BeginAny(); err != nil {
			return handleError(err)
		}
	default:
		return replayapi.ReplayStream400JSONResponse{
			Code:    commonapi.BadRequest,
			Message: "initial_direction must be either \"send\" or \"receive\"",
		}, nil
	}

	return replayapi.ReplayStream201JSONResponse{
		StreamReplayId: int64(streamReplay.StreamReplayID()),
	}, nil
}

func (s *replayServer) GetMessageInfo(
	ctx context.Context,
	req replayapi.GetMessageInfoRequestObject,
) (replayapi.GetMessageInfoResponseObject, error) {
	session := s.getSession(types.ReplaySessionID(req.SessionId))
	if session == nil {
		return replayapi.GetMessageInfo404JSONResponse{
			Code:    commonapi.SessionNotFound,
			Message: "No active replay session found with the requested ID",
		}, nil
	}

	streamReplay := session.GetStreamReplay(types.StreamReplayID(req.StreamReplayId))
	if streamReplay == nil {
		return replayapi.GetMessageInfo404JSONResponse{
			Code:    commonapi.StreamNotFound,
			Message: "No active stream found with the requested ID",
		}, nil
	}

	var direction replayapi.MessageDirection
	switch streamReplay.Direction() {
	case replay.StreamReplayDirectionSend:
		direction = replayapi.Send
	case replay.StreamReplayDirectionRecv:
		direction = replayapi.Receive
	case replay.StreamReplayDirectionEither:
		direction = replayapi.Any
	default:
		direction = replayapi.None
	}

	response := replayapi.GetMessageInfo200JSONResponse{Direction: direction}
	if direction != replayapi.None {
		msgLength, err := streamReplay.GetCurrentMessageLength()
		if err != nil {
			if replay.IsReplayError(err) {
				return replayapi.GetMessageInfo409JSONResponse(convertReplayError(err)), nil
			}

			return nil, err
		}

		response.Length = msgLength
	}

	return &response, nil
}

func (s *replayServer) SendMessage(
	ctx context.Context,
	req replayapi.SendMessageRequestObject,
) (replayapi.SendMessageResponseObject, error) {
	session := s.getSession(types.ReplaySessionID(req.SessionId))
	if session == nil {
		return replayapi.SendMessage404JSONResponse{
			Code:    commonapi.SessionNotFound,
			Message: "No active replay session found with the requested ID",
		}, nil
	}

	// Cancel the session if the request fails for an reason
	completed := atomic.Bool{}
	context.AfterFunc(ctx, func() {
		if !completed.Load() {
			session.Cancel(fmt.Errorf("%w: %w", replay.ErrCanceled, context.Cause(ctx)))
		}
	})

	handleError := func(err error) (replayapi.SendMessageResponseObject, error) {
		session.Cancel(err)

		if replay.IsReplayError(err) {
			return replayapi.SendMessage409JSONResponse(convertReplayError(err)), nil
		}

		return nil, err
	}

	streamReplay := session.GetStreamReplay(types.StreamReplayID(req.StreamReplayId))
	if streamReplay == nil {
		return handleError(replay.ErrNoMatchingStream)
	}

	_, err := io.Copy(streamReplay, req.Body)
	if err != nil {
		return handleError(err)
	}

	if err := streamReplay.FinalizeWrite(); err != nil {
		return handleError(err)
	}

	completed.Store(true)

	return replayapi.SendMessage204Response{}, nil
}

type receiveMessageResponse struct {
	replayapi.ReceiveMessage200ApplicationoctetStreamResponse
	session   *replay.ReplaySession
	completed *atomic.Bool
}

func (r *receiveMessageResponse) VisitReceiveMessageResponse(w http.ResponseWriter) error {
	rc := http.NewResponseController(w)
	streamReplay := r.Body.(*replay.StreamReplay)

	wroteHeader := false
	buf := make([]byte, r.session.ChunkSize())

	iteration := func() error {
		n, err := streamReplay.Read(buf)
		if err != nil && err != io.EOF {
			return err
		}

		eof := err == io.EOF
		if eof {
			if err := streamReplay.FinalizeRead(); err != nil {
				return err
			}
		}

		if n > 0 || eof {
			if !wroteHeader {
				w.Header().Set("Content-Type", "application/octet-stream")
				w.WriteHeader(200)
				wroteHeader = true
			}

			_, err = w.Write(buf[:n])
			if err != nil {
				return err
			}

			_ = rc.Flush()

			if eof {
				return io.EOF
			}
		}

		return nil
	}

	for {
		err := iteration()
		if err == nil {
			continue
		} else if err == io.EOF {
			r.completed.Store(true)
			return nil
		}

		r.session.Cancel(err)
		if !wroteHeader {
			if replay.IsReplayError(err) {
				var jsonBuf bytes.Buffer
				if err := json.NewEncoder(&jsonBuf).Encode(convertReplayError(err)); err != nil {
					return err
				}

				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(409)
				_, err := jsonBuf.WriteTo(w)
				return err
			} else {
				return err
			}
		}

		// Forcefully close the connection/stream because we already wrote the
		// 200 status code and cannot communicate the error any other way.
		panic(http.ErrAbortHandler)
	}
}

func (s *replayServer) ReceiveMessage(
	ctx context.Context,
	req replayapi.ReceiveMessageRequestObject,
) (replayapi.ReceiveMessageResponseObject, error) {
	session := s.getSession(types.ReplaySessionID(req.SessionId))
	if session == nil {
		return replayapi.ReceiveMessage404JSONResponse{
			Code:    commonapi.SessionNotFound,
			Message: "No active replay session found with the requested ID",
		}, nil
	}

	completed := atomic.Bool{}
	context.AfterFunc(ctx, func() {
		if !completed.Load() {
			session.Cancel(fmt.Errorf("%w: %w", replay.ErrCanceled, context.Cause(ctx)))
		}
	})

	handleError := func(err error) (replayapi.ReceiveMessageResponseObject, error) {
		session.Cancel(err)

		if replay.IsReplayError(err) {
			return replayapi.ReceiveMessage409JSONResponse(convertReplayError(err)), nil
		}

		return nil, err
	}

	streamReplay := session.GetStreamReplay(types.StreamReplayID(req.StreamReplayId))
	if streamReplay == nil {
		return handleError(replay.ErrNoMatchingStream)
	}

	return &receiveMessageResponse{
		ReceiveMessage200ApplicationoctetStreamResponse: replayapi.ReceiveMessage200ApplicationoctetStreamResponse{
			Body: streamReplay,
		},
		session:   session,
		completed: &completed,
	}, nil
}

func (s *replayServer) addSession(sessionID types.ReplaySessionID, session *replay.ReplaySession) {
	s.mutex.Lock()
	defer s.mutex.Unlock()

	s.replaySessions[sessionID] = session
}

func (s *replayServer) reserveSessionID() types.ReplaySessionID {
	s.mutex.Lock()
	defer s.mutex.Unlock()

	s.lastSessionID++

	return s.lastSessionID
}

func (s *replayServer) getSession(sessionID types.ReplaySessionID) *replay.ReplaySession {
	s.mutex.Lock()
	defer s.mutex.Unlock()

	if session, ok := s.replaySessions[sessionID]; ok {
		return session
	}

	return nil
}

func (s *replayServer) deleteSession(sessionID types.ReplaySessionID) {
	s.mutex.Lock()
	defer s.mutex.Unlock()

	delete(s.replaySessions, sessionID)
}

func convertReplayError(err error) commonapi.Error {
	var code commonapi.ErrorCode
	switch {
	case errors.Is(err, replay.ErrStreamMismatch):
		code = commonapi.MessageMismatch
	case errors.Is(err, replay.ErrNoMatchingStream):
		code = commonapi.NoMatchingMessage
	case errors.Is(err, replay.ErrStall):
		code = commonapi.ReplaySessionStalled
	case errors.Is(err, replay.ErrCanceled):
		code = commonapi.ReplayCanceled
	default:
		code = commonapi.ReplayFailed
	}

	return commonapi.Error{Code: code, Message: err.Error()}
}
