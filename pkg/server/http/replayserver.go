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
	"strconv"
	"time"

	commonapi "github.com/ivknv/netpb/pkg/api/openapi/common"
	replayapi "github.com/ivknv/netpb/pkg/api/openapi/replay/server"
	"github.com/ivknv/netpb/pkg/playbookstore"
	"github.com/ivknv/netpb/pkg/replay"
	"github.com/ivknv/netpb/pkg/sessionstore"
	"github.com/ivknv/netpb/pkg/types"
)

type replayServer struct {
	playbooks playbookstore.PlaybookStore
	sessions  *sessionstore.SessionStore
	logger    *slog.Logger
}

var _ replayapi.StrictServerInterface = (*replayServer)(nil)

func newReplayServer(
	playbookStore playbookstore.PlaybookStore,
	sessionStore *sessionstore.SessionStore,
	logger *slog.Logger,
) *replayServer {
	return &replayServer{
		playbooks: playbookStore,
		sessions:  sessionStore,
		logger:    logger,
	}
}

func (s *replayServer) StartReplaySession(
	ctx context.Context,
	req replayapi.StartReplaySessionRequestObject,
) (replayapi.StartReplaySessionResponseObject, error) {
	var stallTimeout time.Duration
	if req.Params.StallTimeoutMs != nil {
		stallTimeout = time.Millisecond * time.Duration(*req.Params.StallTimeoutMs)

		if stallTimeout < 0 {
			return replayapi.StartReplaySession400JSONResponse{
				Code:    commonapi.ErrBadRequest,
				Message: "stall_timeout_ms cannot be negative",
			}, nil
		}
	}

	var queryDelay time.Duration
	if req.Params.QueryDelayMs != nil {
		queryDelay = time.Millisecond * time.Duration(*req.Params.QueryDelayMs)
	} else {
		queryDelay = 50 * time.Millisecond
	}

	sessionKey := types.ReplaySessionKey(req.SessionKey)

	handleConflict := func() (replayapi.StartReplaySessionResponseObject, error) {
		return replayapi.StartReplaySession409JSONResponse{
			Code:    commonapi.ErrReplaySessionExists,
			Message: fmt.Sprintf("Replay session %q already exists", sessionKey),
		}, nil
	}

	if !s.sessions.ReserveReplaySessionKey(sessionKey) {
		return handleConflict()
	}

	var session *replay.ReplaySession
	var success bool

	defer func() {
		if success {
			return
		}

		_ = s.sessions.ReleaseReplaySessionKey(sessionKey)
		if session != nil {
			_ = session.Close()
		}
	}()

	playbook, err := s.playbooks.OpenForReplay(ctx, types.PlaybookName(req.Params.PlaybookName))
	if errors.Is(err, playbookstore.ErrCannotOpenPlaybook) {
		return replayapi.StartReplaySession404JSONResponse{
			Code:    commonapi.ErrCannotOpenPlaybook,
			Message: fmt.Sprintf("Cannot open playbook %q", req.Params.PlaybookName),
		}, nil
	} else if errors.Is(err, playbookstore.ErrInvalidPlaybookName) {
		return replayapi.StartReplaySession400JSONResponse{
			Code:    commonapi.ErrInvalidPlaybookName,
			Message: fmt.Sprintf("Invalid playbook filename: %q", req.Params.PlaybookName),
		}, nil
	} else if err != nil {
		return nil, err
	}

	session = replay.NewReplaySession(
		playbook,
		replay.ReplaySessionConfig{
			StallTimeout: stallTimeout,
			Logger:       s.logger.With("SessionKey", req.SessionKey),
			QueryDelay:   queryDelay,
		},
	)

	if err := session.Start(ctx, context.Background()); err != nil {
		return nil, err
	}

	if !s.sessions.AddReplaySession(sessionKey, session) {
		return handleConflict()
	}

	success = true

	return replayapi.StartReplaySession201Response{}, nil
}

func (s *replayServer) EndReplaySession(
	ctx context.Context,
	req replayapi.EndReplaySessionRequestObject,
) (replayapi.EndReplaySessionResponseObject, error) {
	sessionKey := types.ReplaySessionKey(req.SessionKey)
	session := s.sessions.GetReplaySession(sessionKey)
	if session == nil {
		return replayapi.EndReplaySession404JSONResponse{
			Code:    commonapi.ErrReplaySessionNotFound,
			Message: "No active replay session found with the requested key",
		}, nil
	}

	if !session.IsDone() {
		return replayapi.EndReplaySession409JSONResponse{
			Code:    commonapi.ErrReplayNotDone,
			Message: "Session is not done yet",
		}, nil
	}

	if err := session.Close(); err != nil {
		return nil, err
	}

	s.sessions.DeleteReplaySession(sessionKey)

	return replayapi.EndReplaySession204Response{}, nil
}

func (s *replayServer) DeleteReplaySession(
	ctx context.Context,
	req replayapi.DeleteReplaySessionRequestObject,
) (replayapi.DeleteReplaySessionResponseObject, error) {
	sessionKey := types.ReplaySessionKey(req.SessionKey)
	session := s.sessions.GetReplaySession(sessionKey)
	if session == nil {
		return replayapi.DeleteReplaySession404JSONResponse{
			Code:    commonapi.ErrReplaySessionNotFound,
			Message: "No active replay session found with the requested key",
		}, nil
	}

	session.Cancel(fmt.Errorf("%w: canceled by REST API", replay.ErrReplayCanceled))

	if err := session.Close(); err != nil {
		return nil, err
	}

	s.sessions.DeleteReplaySession(sessionKey)

	return replayapi.DeleteReplaySession204Response{}, nil
}

func (s *replayServer) FailReplaySession(
	ctx context.Context,
	req replayapi.FailReplaySessionRequestObject,
) (replayapi.FailReplaySessionResponseObject, error) {
	session := s.sessions.GetReplaySession(types.ReplaySessionKey(req.SessionKey))
	if session == nil {
		return replayapi.FailReplaySession404JSONResponse{
			Code:    commonapi.ErrReplaySessionNotFound,
			Message: "No active replay session found with the requested key",
		}, nil
	}

	var explanation string
	if req.Body != nil {
		maxExplanationLength := 32768
		explanation = *req.Body
		explanation = explanation[:min(maxExplanationLength, len(explanation))]
	}

	session.Cancel(fmt.Errorf("%w: failure cause: %s", replay.ErrReplayCanceled, explanation))

	return replayapi.FailReplaySession204Response{}, nil
}

func (s *replayServer) GetReplaySessionStatus(
	ctx context.Context,
	req replayapi.GetReplaySessionStatusRequestObject,
) (replayapi.GetReplaySessionStatusResponseObject, error) {
	session := s.sessions.GetReplaySession(types.ReplaySessionKey(req.SessionKey))
	if session == nil {
		return replayapi.GetReplaySessionStatus404JSONResponse{
			Code:    commonapi.ErrReplaySessionNotFound,
			Message: "No active replay session found with the requested key",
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

func (s *replayServer) ReplayConversation(
	ctx context.Context,
	req replayapi.ReplayConversationRequestObject,
) (replayapi.ReplayConversationResponseObject, error) {
	if errObj := validatePeerName(req.Params.AgentRole); errObj != nil {
		return replayapi.ReplayConversation400JSONResponse(*errObj), nil
	}

	if errObj := validatePeerName(req.Params.ServerRole); errObj != nil {
		return replayapi.ReplayConversation400JSONResponse(*errObj), nil
	}

	session := s.sessions.GetReplaySession(types.ReplaySessionKey(req.SessionKey))
	if session == nil {
		return replayapi.ReplayConversation404JSONResponse{
			Code:    commonapi.ErrReplaySessionNotFound,
			Message: "No active replay session found with the requested key",
		}, nil
	}

	conversationReplay, err := session.BeginConversation(
		types.AgentRole(req.Params.AgentRole),
		types.ServerRole(req.Params.ServerRole),
	)
	if err != nil {
		session.Cancel(err)

		if isReplayConflictError(err) {
			return replayapi.ReplayConversation409JSONResponse(convertReplayError(err)), nil
		}

		return nil, err
	}

	return replayapi.ReplayConversation201JSONResponse{
		ConversationReplayId: int64(conversationReplay.Config().ReplayID),
	}, nil
}

func (s *replayServer) DeleteConversationReplay(
	ctx context.Context,
	req replayapi.DeleteConversationReplayRequestObject,
) (replayapi.DeleteConversationReplayResponseObject, error) {
	session := s.sessions.GetReplaySession(types.ReplaySessionKey(req.SessionKey))
	if session == nil {
		return replayapi.DeleteConversationReplay404JSONResponse{
			Code:    commonapi.ErrReplaySessionNotFound,
			Message: "No active replay session found with the requested key",
		}, nil
	}

	replayID := types.ConversationReplayID(req.ConversationReplayId)

	conversationReplay := session.GetConversationReplay(replayID)
	if conversationReplay == nil {
		return replayapi.DeleteConversationReplay404JSONResponse{
			Code:    commonapi.ErrReplayConversationNotFound,
			Message: "No active conversation replay found with the requested ID",
		}, nil
	}

	session.DeleteConversation(replayID)

	return replayapi.DeleteConversationReplay204Response{}, nil
}

func (s *replayServer) SendMessage(
	ctx context.Context,
	req replayapi.SendMessageRequestObject,
) (replayapi.SendMessageResponseObject, error) {
	session := s.sessions.GetReplaySession(types.ReplaySessionKey(req.SessionKey))
	if session == nil {
		return replayapi.SendMessage404JSONResponse{
			Code:    commonapi.ErrReplaySessionNotFound,
			Message: "No active replay session found with the requested key",
		}, nil
	}

	writeCtx, cancel := context.WithCancelCause(session.Context())
	stop := context.AfterFunc(ctx, func() {
		cancel(fmt.Errorf("HTTP request was interrupted: %w", ctx.Err()))
	})
	defer func() { _ = stop() }()

	handleError := func(err error) (replayapi.SendMessageResponseObject, error) {
		if errors.Is(err, context.Canceled) {
			if session.Context().Err() != nil {
				err = context.Cause(session.Context())
			} else if writeCtx.Err() != nil {
				err = context.Cause(writeCtx)
			}
		}

		session.Cancel(err)

		if isReplayConflictError(err) {
			return replayapi.SendMessage409JSONResponse(convertReplayError(err)), nil
		}

		return nil, err
	}

	conversationReplay := session.GetConversationReplay(types.ConversationReplayID(req.ConversationReplayId))
	if conversationReplay == nil {
		return replayapi.SendMessage404JSONResponse{
			Code:    commonapi.ErrReplayConversationNotFound,
			Message: "No active conversation replay found with the requested ID",
		}, nil
	}

	streamReplay := conversationReplay.GetOrMakeStreamReplay(types.Slot(req.Slot))

	endOfStream := req.Params.EndOfStream != nil && *req.Params.EndOfStream
	endOfConversation := req.Params.EndOfConversation != nil && *req.Params.EndOfConversation

	queryDelay := session.Config().QueryDelay
	if req.Params.QueryDelayMs != nil {
		queryDelay = time.Millisecond * time.Duration(*req.Params.QueryDelayMs)
	}

	writer, err := streamReplay.WriteMessage(
		writeCtx,
		endOfStream,
		endOfConversation,
		queryDelay,
	)
	if err != nil {
		return handleError(err)
	}

	_, err = io.Copy(writer, req.Body)
	if err != nil {
		return handleError(err)
	}

	if err := writer.Close(); err != nil {
		return handleError(err)
	}

	if conversationReplay.IsOver() {
		session.DeleteConversation(conversationReplay.Config().ReplayID)
	}

	return replayapi.SendMessage204Response{}, nil
}

type receiveMessageResponse struct {
	readCtx            context.Context
	body               *replay.MessageReplayReader
	session            *replay.ReplaySession
	conversationReplay *replay.ConversationReplay
}

func (r *receiveMessageResponse) VisitReceiveMessageResponse(w http.ResponseWriter) error {
	rc := http.NewResponseController(w)
	reader := r.body

	wroteHeader := false
	buf := make([]byte, r.session.ChunkSize())

	iteration := func() error {
		n, err := reader.Read(buf)
		if err != nil && err != io.EOF {
			return err
		}

		eof := reader.EndOfMessage()
		if eof {
			if err := reader.Close(); err != nil {
				return err
			}
		}

		if r.conversationReplay.IsOver() {
			r.session.DeleteConversation(r.conversationReplay.Config().ReplayID)
		}

		if n > 0 || eof {
			if !wroteHeader {
				w.Header().Set("Content-Type", "application/octet-stream")
				w.Header().Set("X-End-Of-Stream", strconv.FormatBool(reader.EndOfStream()))
				w.Header().Set("X-End-Of-Conversation", strconv.FormatBool(reader.EndOfConversation()))
				w.WriteHeader(200)
				wroteHeader = true
			}

			// Avoid potential error due to context cancellation when we have
			// nothing left to write anymore.
			if n > 0 {
				_, err = w.Write(buf[:n])
				if err != nil {
					return err
				}

				_ = rc.Flush()
			}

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
			return nil
		}

		if errors.Is(err, context.Canceled) {
			if r.session.Context().Err() != nil {
				err = context.Cause(r.session.Context())
			} else if r.readCtx.Err() != nil {
				err = context.Cause(r.readCtx)
			}
		}

		r.session.Cancel(err)

		if !wroteHeader {
			if isReplayConflictError(err) {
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
	session := s.sessions.GetReplaySession(types.ReplaySessionKey(req.SessionKey))
	if session == nil {
		return replayapi.ReceiveMessage404JSONResponse{
			Code:    commonapi.ErrReplaySessionNotFound,
			Message: "No active replay session found with the requested key",
		}, nil
	}

	conversationReplay := session.GetConversationReplay(types.ConversationReplayID(req.ConversationReplayId))
	if conversationReplay == nil {
		return replayapi.ReceiveMessage404JSONResponse{
			Code:    commonapi.ErrReplayConversationNotFound,
			Message: "No active conversation replay found with the requested ID",
		}, nil
	}

	streamReplay := conversationReplay.GetOrMakeStreamReplay(types.Slot(req.Slot))

	queryDelay := session.Config().QueryDelay
	if req.Params.QueryDelayMs != nil {
		queryDelay = time.Millisecond * time.Duration(*req.Params.QueryDelayMs)
	}

	readCtx, cancel := context.WithCancelCause(session.Context())
	_ = context.AfterFunc(ctx, func() {
		cancel(fmt.Errorf("HTTP request was interrupted: %w", ctx.Err()))
	})

	reader, err := streamReplay.ReadMessage(readCtx, queryDelay)
	if err != nil {
		if errors.Is(err, context.Canceled) && readCtx.Err() != nil {
			err = context.Cause(readCtx)
		}

		session.Cancel(err)

		if isReplayConflictError(err) {
			return replayapi.ReceiveMessage409JSONResponse(convertReplayError(err)), nil
		}

		return nil, err
	}

	return &receiveMessageResponse{
		readCtx:            readCtx,
		body:               reader,
		session:            session,
		conversationReplay: conversationReplay,
	}, nil
}

type probeConversationResponse struct {
	readCtx            context.Context
	body               *replay.MessageReplayReader
	session            *replay.ReplaySession
	conversationReplay *replay.ConversationReplay
}

func (r *probeConversationResponse) VisitProbeConversationResponse(w http.ResponseWriter) error {
	rc := http.NewResponseController(w)
	reader := r.body

	wroteHeader := false
	buf := make([]byte, r.session.ChunkSize())

	iteration := func() error {
		n, err := reader.Read(buf)
		if err != nil {
			if _, ok := errors.AsType[*replay.ChunkMismatchError](err); ok {
				r.conversationReplay.Abandon()
				r.session.DeleteConversation(r.conversationReplay.Config().ReplayID)
				return err
			} else if err != io.EOF {
				return err
			}
		}

		eof := reader.EndOfMessage()
		if eof {
			if err := reader.Close(); err != nil {
				return err
			}
		}

		if r.conversationReplay.IsOver() {
			r.session.DeleteConversation(r.conversationReplay.Config().ReplayID)
		}

		if n > 0 || eof {
			if !wroteHeader {
				replayID := int64(r.conversationReplay.Config().ReplayID)
				endOfStream := reader.EndOfStream()
				endOfConversation := reader.EndOfConversation()

				w.Header().Set("Content-Type", "application/octet-stream")
				w.Header().Set("X-Conversation-Replay-ID", strconv.FormatInt(replayID, 10))
				w.Header().Set("X-End-Of-Stream", strconv.FormatBool(endOfStream))
				w.Header().Set("X-End-Of-Conversation", strconv.FormatBool(endOfConversation))
				w.WriteHeader(200)
				wroteHeader = true
			}

			if n > 0 {
				_, err = w.Write(buf[:n])
				if err != nil {
					return err
				}

				_ = rc.Flush()
			}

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
			return nil
		}

		if errors.Is(err, context.Canceled) {
			if r.session.Context().Err() != nil {
				err = context.Cause(r.session.Context())
			} else if r.readCtx.Err() != nil {
				err = context.Cause(r.readCtx)
			}
		}

		if _, ok := errors.AsType[*replay.ChunkMismatchError](err); !ok {
			r.session.Cancel(err)
		}

		if !wroteHeader {
			if _, ok := errors.AsType[*replay.ChunkMismatchError](err); !ok {
				w.WriteHeader(204)
				return nil
			} else if isReplayConflictError(err) {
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

func (s *replayServer) ProbeConversation(
	ctx context.Context,
	req replayapi.ProbeConversationRequestObject,
) (replayapi.ProbeConversationResponseObject, error) {
	if errObj := validatePeerName(req.Params.AgentRole); errObj != nil {
		return replayapi.ProbeConversation400JSONResponse(*errObj), nil
	}

	if errObj := validatePeerName(req.Params.ServerRole); errObj != nil {
		return replayapi.ProbeConversation400JSONResponse(*errObj), nil
	}

	session := s.sessions.GetReplaySession(types.ReplaySessionKey(req.SessionKey))
	if session == nil {
		return replayapi.ProbeConversation404JSONResponse{
			Code:    commonapi.ErrReplaySessionNotFound,
			Message: "No active replay session found with the requested key",
		}, nil
	}

	queryDelay := session.Config().QueryDelay
	if req.Params.QueryDelayMs != nil {
		queryDelay = time.Millisecond * time.Duration(*req.Params.QueryDelayMs)
	}

	conversationReplay, err := session.BeginConversation(
		types.AgentRole(req.Params.AgentRole),
		types.ServerRole(req.Params.ServerRole),
	)
	if errors.Is(err, replay.ErrReplayDone) {
		return replayapi.ProbeConversation204Response{}, nil
	} else if err != nil {
		session.Cancel(err)

		if isReplayConflictError(err) {
			return replayapi.ProbeConversation409JSONResponse(convertReplayError(err)), nil
		}

		return nil, err
	}

	readCtx, cancel := context.WithCancelCause(session.Context())
	_ = context.AfterFunc(ctx, func() {
		cancel(fmt.Errorf("HTTP request was interrupted: %w", ctx.Err()))
	})

	streamReplay := conversationReplay.GetOrMakeStreamReplay(types.Slot(req.Params.Slot))
	reader, err := streamReplay.ReadMessage(readCtx, queryDelay)
	if err != nil {
		if errors.Is(err, context.Canceled) && readCtx.Err() != nil {
			err = context.Cause(readCtx)
		}

		session.Cancel(err)

		if isReplayConflictError(err) {
			return replayapi.ProbeConversation409JSONResponse(convertReplayError(err)), nil
		}

		return nil, err
	}

	return &probeConversationResponse{
		readCtx:            readCtx,
		body:               reader,
		session:            session,
		conversationReplay: conversationReplay,
	}, nil
}

func (s *replayServer) GetStreamReaderStatus(
	ctx context.Context,
	req replayapi.GetStreamReaderStatusRequestObject,
) (replayapi.GetStreamReaderStatusResponseObject, error) {
	session := s.sessions.GetReplaySession(types.ReplaySessionKey(req.SessionKey))
	if session == nil {
		return replayapi.GetStreamReaderStatus404JSONResponse{
			Code:    commonapi.ErrReplaySessionNotFound,
			Message: "No active replay session found with the requested key",
		}, nil
	}

	conversationReplay := session.GetConversationReplay(types.ConversationReplayID(req.ConversationReplayId))
	if conversationReplay == nil {
		return replayapi.GetStreamReaderStatus404JSONResponse{
			Code:    commonapi.ErrReplayConversationNotFound,
			Message: "No active conversation replay found with the requested ID",
		}, nil
	}

	streamReplay := conversationReplay.GetStreamReplay(types.Slot(req.Slot))

	if streamReplay == nil {
		return replayapi.GetStreamReaderStatus404JSONResponse{
			Code:    commonapi.ErrReplayStreamNotFound,
			Message: "No active stream replay found with the requested slot number",
		}, nil
	}

	status := streamReplay.ReaderStatus()
	return replayapi.GetStreamReaderStatus200JSONResponse{
		EndOfMessage: status.EndOfMessage,
		Position:     status.Position,
	}, nil
}

func convertReplayError(err error) commonapi.Error {
	if e, ok := errors.AsType[*replay.ChunkMismatchError](err); ok {
		errObj := commonapi.Error{
			Code:              commonapi.ErrReplayChunkMismatch,
			Message:           err.Error(),
			ReplayId:          new(int64(e.ReplayID)),
			Slot:              new(commonapi.Slot(e.Slot)),
			Sender:            new(commonapi.PeerName(e.Sender)),
			Receiver:          new(commonapi.PeerName(e.Receiver)),
			PreviousHash:      new(string(e.PreviousHash)),
			MinSequenceNumber: new(int64(e.MinSequenceNumber)),
		}

		if e.DataInfo != nil {
			buf := make([]byte, len(e.DataInfo.Data))
			copy(buf, []byte(e.DataInfo.Data))
			errObj.Data = &buf

			errObj.Hash = new(e.DataInfo.Hash)
			errObj.EndOfMessage = new(e.DataInfo.EndOfMessage)
			errObj.EndOfStream = new(e.DataInfo.EndOfStream)
			errObj.EndOfConversation = new(e.DataInfo.EndOfConversation)
		}

		return errObj
	}

	var code commonapi.ErrorCode
	switch {
	case errors.Is(err, replay.ErrReplayDone):
		code = commonapi.ErrReplayDone
	case errors.Is(err, replay.ErrReplayStalled):
		code = commonapi.ErrReplayStalled
	case errors.Is(err, replay.ErrReplayCanceled):
		code = commonapi.ErrReplayCanceled
	default:
		code = commonapi.ErrReplayFailed
	}

	return commonapi.Error{Code: code, Message: err.Error()}
}

func isReplayConflictError(err error) bool {
	if _, ok := errors.AsType[*replay.ChunkMismatchError](err); ok {
		return true
	}

	return errors.Is(err, replay.ErrReplayDone) ||
		errors.Is(err, replay.ErrReplayNotDone) ||
		errors.Is(err, replay.ErrReplayStalled) ||
		errors.Is(err, replay.ErrReplayCanceled)
}
