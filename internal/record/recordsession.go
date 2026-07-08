package record

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"

	"github.com/ivknv/netpb/pkg/database"
)

// [RecordSession] manages a single recording session. All recorded data is
// written atomically: everything is staged in a transaction until
// [RecordSession.Commit] or [RecordSession.Rollback] is called.
//
// Use [OpenRecordSession] to create a new session. Within a session, create
// conversations with [RecordSession.StartNewConversation].
//
// [RecordSession] is safe for concurrent use.
type RecordSession struct {
	ctx                context.Context
	mutex              sync.Mutex
	chunkdb            *database.ChunkDatabase
	tx                 *database.ChunkDatabaseTx
	lastSequenceNumber int64
	lastMsgID          atomic.Int64
	lastConversationID atomic.Int64
	chunkSize          int

	conversations map[int64]*Conversation
}

// OpenRecordSession creates a new recording session backed by a SQLite
// database. dbPath must be a valid writable SQLite URI
// (e.g., "file:/path/to/session.db?mode=rwc").
//
// The session begins with a transaction and creates the database schema
// if it does not already exist. Every chunk written during recording is
// staged until [RecordSession.Commit] persists everything atomically or
// [RecordSession.Rollback] discards it.
//
// chunkSize determines the maximum size of individual chunk data stored
// in the database. Larger values may reduce the number of chunks per message but
// also lead to more buffering - interleaving will become more coarse, message
// matching during replay may also require more buffering as a result.
//
// Returns a database error if the database cannot be opened, a transaction
// cannot be started, or the schema cannot be created.
func OpenRecordSession(ctx context.Context, dbPath string, chunkSize int) (*RecordSession, error) {
	db, err := database.OpenChunkDatabase(ctx, dbPath, chunkSize, true)
	if err != nil {
		return nil, err
	}

	tx, err := db.Begin()
	if err != nil {
		_ = db.Close()
		return nil, err
	}

	return &RecordSession{
		ctx:           ctx,
		chunkdb:       db,
		tx:            tx,
		chunkSize:     chunkSize,
		conversations: make(map[int64]*Conversation),
	}, nil
}

// Start recording a new conversation. Returns a [Conversation] instance, which
// allows recording individual messages. All chunks of the conversation will have
// label set to the provided value.
func (s *RecordSession) StartNewConversation(label string) *Conversation {
	conversationID := s.allocateNewConversationID()
	conversation := Conversation{
		id:        conversationID,
		label:     label,
		chunkSize: s.chunkSize,
		session:   s,
		messages:  make(map[int64]*Message),
	}

	s.mutex.Lock()
	defer s.mutex.Unlock()

	s.conversations[conversationID] = &conversation

	return &conversation
}

// Get an instance of [Conversation] for the given conversation ID. If the
// instance is not found, returns nil.
func (s *RecordSession) GetConversation(conversationID int64) *Conversation {
	s.mutex.Lock()
	defer s.mutex.Unlock()

	return s.conversations[conversationID]
}

// Persists all recorded data to the database atomically. The session must not
// be used after [RecordSession.Commit] returns.
//
// Returns a database error if the transaction or database file cannot be
// closed.
func (s *RecordSession) Commit() error {
	s.mutex.Lock()
	defer s.mutex.Unlock()

	if len(s.conversations) != 0 {
		return fmt.Errorf("cannot save playbook: %w", ErrUnfinishedConversations)
	}

	if err := s.tx.Commit(); err != nil {
		_ = s.chunkdb.Close()
		return err
	}

	return s.chunkdb.Close()
}

// Discards all data recorded since the session was opened. The session must
// not be used after [RecordSession.Rollback] returns.
//
// Returns a database error if the transaction or database file cannot be
// closed.
func (s *RecordSession) Rollback() error {
	s.mutex.Lock()
	defer s.mutex.Unlock()

	var firstErr error

	for conversationID, conversation := range s.conversations {
		if err := conversation.Close(); err != nil && firstErr == nil {
			firstErr = err
		}

		delete(s.conversations, conversationID)
	}

	if err := s.tx.Rollback(); err != nil && firstErr == nil {
		firstErr = err
	}

	if err := s.chunkdb.Close(); err != nil && firstErr == nil {
		firstErr = err
	}

	return firstErr
}

func (s *RecordSession) allocateNewConversationID() int64 {
	return s.lastConversationID.Add(1)
}

func (s *RecordSession) allocateNewMsgID() int64 {
	return s.lastMsgID.Add(1)
}

func (s *RecordSession) deleteMessage(conversationID int64, msgID int64) error {
	s.mutex.Lock()
	defer s.mutex.Unlock()

	err := s.tx.DeleteMessage(s.ctx, conversationID, msgID)
	if err != nil {
		return err
	}

	return nil
}

func (s *RecordSession) finalizeConversation(conversation *Conversation) error {
	s.mutex.Lock()
	defer s.mutex.Unlock()

	conversation.mutex.Lock()
	defer conversation.mutex.Unlock()

	if conversation.currentMessage != nil {
		return fmt.Errorf("cannot finalize conversation: %w", ErrUnfinishedMessage)
	}

	if err := s.tx.FinalizeConversation(s.ctx, conversation.id); err != nil {
		return err
	}

	conversation.finalized = true
	delete(s.conversations, conversation.id)

	return nil
}

type recordSessionMessageWriterOutput struct {
	session *RecordSession
}

func (o *recordSessionMessageWriterOutput) WriteChunk(chunk database.Chunk) error {
	o.session.mutex.Lock()
	defer o.session.mutex.Unlock()

	chunk.SequenceNumber = o.session.lastSequenceNumber + 1
	err := o.session.tx.AddChunk(o.session.ctx, chunk)
	if err != nil {
		return err
	}

	o.session.lastSequenceNumber = chunk.SequenceNumber

	return nil
}

func (o *recordSessionMessageWriterOutput) Close() error {
	return nil
}
