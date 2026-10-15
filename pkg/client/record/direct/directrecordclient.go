package direct

import (
	"context"
	"errors"

	recordclient "github.com/ivknv/netpb/pkg/client/record"
	"github.com/ivknv/netpb/pkg/playbookstore"
	record "github.com/ivknv/netpb/pkg/record"
	"github.com/ivknv/netpb/pkg/sessionstore"
	"github.com/ivknv/netpb/pkg/types"
)

var _ recordclient.RecordClient = (*DirectRecordClient)(nil)

// DirectRecordClient is an implementation of [recordclient.RecordClient] that
// uses the Go API directly without any networking.
type DirectRecordClient struct {
	playbooks playbookstore.PlaybookStore
	sessions  *sessionstore.SessionStore
}

// NewDirectRecordClient creates a new instance of [DirectRecordClient]. It
// will use playbookStore for writing playbooks and sessionStore to manage
// recording sessions.
func NewDirectRecordClient(
	playbookStore playbookstore.PlaybookStore,
	sessionStore *sessionstore.SessionStore,
) *DirectRecordClient {
	return &DirectRecordClient{playbooks: playbookStore, sessions: sessionStore}
}

func (c *DirectRecordClient) StartSession(
	ctx context.Context,
	sessionKey types.RecordSessionKey,
	playbookName types.PlaybookName,
	chunkSize int,
) error {
	if !c.sessions.ReserveRecordSessionKey(sessionKey) {
		return record.ErrRecordSessionExists
	}

	var success bool
	defer func() {
		if !success {
			_ = c.sessions.ReleaseRecordSessionKey(sessionKey)
		}
	}()

	output, err := c.playbooks.OpenForRecording(
		ctx,
		types.PlaybookName(playbookName),
		chunkSize,
	)
	if errors.Is(err, playbookstore.ErrCannotCreatePlaybook) {
		return playbookstore.ErrCannotCreatePlaybook
	} else if errors.Is(err, playbookstore.ErrInvalidPlaybookName) {
		return playbookstore.ErrInvalidPlaybookName
	} else if err != nil {
		return err
	}

	if !c.sessions.AddRecordSession(sessionKey, record.NewRecordSession(output)) {
		return record.ErrRecordSessionExists
	}
	success = true

	return nil
}

func (c *DirectRecordClient) SavePlaybook(ctx context.Context, sessionKey types.RecordSessionKey) error {
	session := c.sessions.GetRecordSession(sessionKey)
	if session == nil {
		return record.ErrRecordSessionNotFound
	}

	if err := session.Save(); err != nil {
		return err
	}

	err := session.Close()
	c.sessions.DeleteRecordSession(sessionKey)
	return err
}

func (c *DirectRecordClient) CancelSession(ctx context.Context, sessionKey types.RecordSessionKey) error {
	session := c.sessions.GetRecordSession(sessionKey)
	if session == nil {
		return record.ErrRecordSessionNotFound
	}

	err := session.Close()
	c.sessions.DeleteRecordSession(sessionKey)
	return err
}

func (c *DirectRecordClient) StartNewConversation(ctx context.Context, sessionKey types.RecordSessionKey) (types.ConversationID, error) {
	session := c.sessions.GetRecordSession(sessionKey)
	if session == nil {
		return 0, record.ErrRecordSessionNotFound
	}

	conversation := session.StartNewConversation()
	return conversation.ID(), nil
}

func (c *DirectRecordClient) DiscardConversation(
	ctx context.Context,
	sessionKey types.RecordSessionKey,
	conversationID types.ConversationID,
) error {
	session := c.sessions.GetRecordSession(sessionKey)
	if session == nil {
		return record.ErrRecordSessionNotFound
	}

	conversation := session.GetConversation(conversationID)
	if conversation == nil {
		return record.ErrRecordConversationNotFound
	}

	return conversation.Discard()
}

func (c *DirectRecordClient) RecordMessage(
	ctx context.Context,
	sessionKey types.RecordSessionKey,
	conversationID types.ConversationID,
	slot types.Slot,
	params recordclient.RecordMessageParams,
) (recordclient.MessageRecorderClient, error) {
	writer := &DirectMessageRecorderClient{
		ctx:               ctx,
		sessionKey:        sessionKey,
		conversationID:    conversationID,
		slot:              slot,
		sender:            params.Sender,
		receiver:          params.Receiver,
		endOfStream:       params.EndOfStream,
		endOfConversation: params.EndOfConversation,
		sessionStore:      c.sessions,
	}

	if err := writer.start(); err != nil {
		return nil, err
	}

	return writer, nil
}
