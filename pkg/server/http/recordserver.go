package http

import (
	"context"
	"errors"
	"fmt"
	"io"

	commonapi "github.com/ivknv/netpb/pkg/api/openapi/common"
	recordapi "github.com/ivknv/netpb/pkg/api/openapi/record/server"
	recordclient "github.com/ivknv/netpb/pkg/client/record"
	directclient "github.com/ivknv/netpb/pkg/client/record/direct"
	"github.com/ivknv/netpb/pkg/playbookstore"
	"github.com/ivknv/netpb/pkg/record"
	"github.com/ivknv/netpb/pkg/sessionstore"
	"github.com/ivknv/netpb/pkg/types"
)

type recordServer struct {
	client *directclient.DirectRecordClient
}

var _ recordapi.StrictServerInterface = (*recordServer)(nil)

// Default maximum size of a single chunk's data in bytes. Used when no
// explicit chunk size is configured.
const defaultRecordChunkSize int = 32 * 1024

func newRecordServer(
	playbookStore playbookstore.PlaybookStore,
	sessionStore *sessionstore.SessionStore,
) *recordServer {
	return &recordServer{client: directclient.NewDirectRecordClient(playbookStore, sessionStore)}
}

func (s *recordServer) StartRecordSession(
	ctx context.Context,
	req recordapi.StartRecordSessionRequestObject,
) (recordapi.StartRecordSessionResponseObject, error) {
	if errObj := validateSessionKey(req.SessionKey); errObj != nil {
		return recordapi.StartRecordSession400JSONResponse(*errObj), nil
	}

	chunkSize := defaultRecordChunkSize
	if req.Params.ChunkSize != nil && *req.Params.ChunkSize > 0 {
		chunkSize = int(*req.Params.ChunkSize)
	}

	sessionKey := types.RecordSessionKey(req.SessionKey)

	err := s.client.StartSession(
		ctx,
		sessionKey,
		types.PlaybookName(req.Params.PlaybookName),
		chunkSize,
	)
	if err != nil {
		if isRecordConflictError(err) {
			return recordapi.StartRecordSession409JSONResponse(convertRecordError(err)), nil
		} else if errors.Is(err, playbookstore.ErrCannotCreatePlaybook) {
			return recordapi.StartRecordSession409JSONResponse{
				Code:    commonapi.ErrCannotCreatePlaybook,
				Message: fmt.Sprintf("Cannot create playbook %q", req.Params.PlaybookName),
			}, nil
		} else if errors.Is(err, playbookstore.ErrInvalidPlaybookName) {
			return recordapi.StartRecordSession400JSONResponse{
				Code:    commonapi.ErrInvalidPlaybookName,
				Message: fmt.Sprintf("Invalid playbook filename: %q", req.Params.PlaybookName),
			}, nil
		}

		return nil, err
	}

	return recordapi.StartRecordSession201Response{}, nil
}

func (s *recordServer) DeleteRecordSession(
	ctx context.Context,
	req recordapi.DeleteRecordSessionRequestObject,
) (recordapi.DeleteRecordSessionResponseObject, error) {
	sessionKey := types.RecordSessionKey(req.SessionKey)
	if err := s.client.CancelSession(ctx, sessionKey); err != nil {
		if errors.Is(err, record.ErrRecordSessionNotFound) {
			return recordapi.DeleteRecordSession404JSONResponse{
				Code:    commonapi.ErrRecordSessionNotFound,
				Message: "No active recording session found with the requested key",
			}, nil
		}

		return nil, err
	}

	return recordapi.DeleteRecordSession204Response{}, nil
}

func (s *recordServer) SavePlaybook(
	ctx context.Context,
	req recordapi.SavePlaybookRequestObject,
) (recordapi.SavePlaybookResponseObject, error) {
	sessionKey := types.RecordSessionKey(req.SessionKey)
	if err := s.client.SavePlaybook(ctx, sessionKey); err != nil {
		if errors.Is(err, record.ErrRecordSessionNotFound) {
			return recordapi.SavePlaybook404JSONResponse{
				Code:    commonapi.ErrRecordSessionNotFound,
				Message: "No active recording session found with the requested key",
			}, nil
		} else if isRecordConflictError(err) {
			return recordapi.SavePlaybook409JSONResponse(convertRecordError(err)), nil
		}

		return nil, err
	}

	return recordapi.SavePlaybook204Response{}, nil
}

func (s *recordServer) StartConversation(
	ctx context.Context,
	req recordapi.StartConversationRequestObject,
) (recordapi.StartConversationResponseObject, error) {
	sessionKey := types.RecordSessionKey(req.SessionKey)

	id, err := s.client.StartNewConversation(ctx, sessionKey)
	if err != nil {
		if errors.Is(err, record.ErrRecordSessionNotFound) {
			return recordapi.StartConversation404JSONResponse{
				Code:    commonapi.ErrRecordSessionNotFound,
				Message: "No active recording session found with the requested key",
			}, nil
		}

		return nil, err
	}

	return recordapi.StartConversation201JSONResponse{ConversationId: int64(id)}, nil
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

	var endOfStream bool
	var endOfConversation bool

	if req.Params.EndOfStream != nil {
		endOfStream = *req.Params.EndOfStream
	}

	if req.Params.EndOfConversation != nil {
		endOfConversation = *req.Params.EndOfConversation
	}

	handleError := func(err error) (recordapi.RecordMessageResponseObject, error) {
		if isRecordConflictError(err) {
			return recordapi.RecordMessage409JSONResponse(convertRecordError(err)), nil
		} else if errors.Is(err, record.ErrRecordSessionNotFound) {
			return recordapi.RecordMessage404JSONResponse{
				Code:    commonapi.ErrRecordSessionNotFound,
				Message: "No active recording session found with the requested key",
			}, nil
		} else if errors.Is(err, record.ErrRecordConversationNotFound) {
			return recordapi.RecordMessage404JSONResponse{
				Code:    commonapi.ErrRecordConversationNotFound,
				Message: "No active conversation found with the requested ID",
			}, nil
		}

		return nil, err
	}

	writer, err := s.client.RecordMessage(
		ctx,
		types.RecordSessionKey(req.SessionKey),
		types.ConversationID(req.ConversationId),
		types.Slot(req.Slot),
		recordclient.RecordMessageParams{
			Sender:            types.Sender(req.Params.Sender),
			Receiver:          types.Receiver(req.Params.Receiver),
			EndOfStream:       endOfStream,
			EndOfConversation: endOfConversation,
		},
	)
	if err != nil {
		return handleError(err)
	}

	defer func() { _ = writer.Close() }()

	if _, err := io.Copy(writer, req.Body); err != nil {
		return handleError(err)
	}

	if err := writer.Close(); err != nil {
		return handleError(err)
	}

	return recordapi.RecordMessage201Response{}, nil
}

func (s *recordServer) DiscardRecordedConversation(
	ctx context.Context,
	req recordapi.DiscardRecordedConversationRequestObject,
) (recordapi.DiscardRecordedConversationResponseObject, error) {
	sessionKey := types.RecordSessionKey(req.SessionKey)
	conversationID := types.ConversationID(req.ConversationId)
	if err := s.client.DiscardConversation(ctx, sessionKey, conversationID); err != nil {
		if isRecordConflictError(err) {
			return recordapi.DiscardRecordedConversation409JSONResponse(convertRecordError(err)), nil
		} else if errors.Is(err, record.ErrRecordSessionNotFound) {
			return recordapi.DiscardRecordedConversation404JSONResponse{
				Code:    commonapi.ErrRecordSessionNotFound,
				Message: "No active recording session found with the requested key",
			}, nil
		} else if errors.Is(err, record.ErrRecordConversationNotFound) {
			return recordapi.DiscardRecordedConversation404JSONResponse{
				Code:    commonapi.ErrRecordConversationNotFound,
				Message: "No active conversation found with the requested ID",
			}, nil
		}

		return nil, err
	}

	return recordapi.DiscardRecordedConversation204Response{}, nil
}

func convertRecordError(err error) commonapi.Error {
	var code commonapi.ErrorCode
	switch {
	case errors.Is(err, record.ErrRecordSessionExists):
		code = commonapi.ErrRecordSessionExists
	case errors.Is(err, record.ErrRecordStreamExists):
		code = commonapi.ErrRecordStreamExists
	case errors.Is(err, record.ErrRecordUnfinishedMessage):
		code = commonapi.ErrRecordUnfinishedMessage
	case errors.Is(err, record.ErrRecordUnfinishedConversations):
		code = commonapi.ErrRecordUnfinishedConversations
	case errors.Is(err, record.ErrRecordUnfinishedStreams):
		code = commonapi.ErrRecordUnfinishedStreams
	case errors.Is(err, record.ErrRecordStreamFinalized):
		code = commonapi.ErrRecordStreamFinalized
	case errors.Is(err, record.ErrRecordConversationFinalized):
		code = commonapi.ErrRecordConversationFinalized
	case errors.Is(err, record.ErrRecordConversationNotEmpty):
		code = commonapi.ErrRecordConversationNotEmpty
	default:
		panic(fmt.Errorf("invalid record error: %v", err))
	}

	return commonapi.Error{Code: code, Message: err.Error()}
}

func isRecordConflictError(err error) bool {
	return errors.Is(err, record.ErrRecordSessionExists) ||
		errors.Is(err, record.ErrRecordStreamExists) ||
		errors.Is(err, record.ErrRecordUnfinishedMessage) ||
		errors.Is(err, record.ErrRecordUnfinishedConversations) ||
		errors.Is(err, record.ErrRecordUnfinishedStreams) ||
		errors.Is(err, record.ErrRecordStreamFinalized) ||
		errors.Is(err, record.ErrRecordConversationFinalized) ||
		errors.Is(err, record.ErrRecordConversationNotEmpty)
}
