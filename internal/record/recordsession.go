package record

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"

	"github.com/ivknv/netpb/pkg/database"
	"github.com/ivknv/netpb/pkg/types"
)

// [RecordSession] manages a single recording session. All recorded data is
// written atomically: everything is staged in a transaction until
// [RecordSession.Commit] or [RecordSession.Rollback] is called.
//
// Use [OpenRecordSession] to create a new recording session. Within a session,
// record conversations with [RecordSession.StartNewConversation].
//
// [RecordSession] is safe for concurrent use.
type RecordSession struct {
	ctx                context.Context
	mutex              sync.Mutex
	playbook           *database.Playbook
	tx                 *database.PlaybookTx
	lastSequenceNumber types.SequenceNumber
	lastConversationID atomic.Int64
	chunkSize          int

	conversations map[types.ConversationID]*RecordedConversation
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
	db, err := database.OpenPlaybook(ctx, dbPath, chunkSize, true)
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
		playbook:      db,
		tx:            tx,
		chunkSize:     chunkSize,
		conversations: make(map[types.ConversationID]*RecordedConversation),
	}, nil
}

// Start recording a new conversation. Returns a [RecordedConversation]
// instance, which allows recording conversation's streams.
func (s *RecordSession) StartNewConversation() *RecordedConversation {
	conversationID := s.allocateNewConversationID()
	conversation := RecordedConversation{
		id:        conversationID,
		chunkSize: s.chunkSize,
		session:   s,
		slots:     make(map[types.Slot]*RecordedStream),
	}

	s.mutex.Lock()
	defer s.mutex.Unlock()

	s.conversations[conversationID] = &conversation

	return &conversation
}

// Get an instance of [RecordedConversation] for the given conversation ID. If
// the instance is not found, returns nil.
func (s *RecordSession) GetConversation(conversationID types.ConversationID) *RecordedConversation {
	s.mutex.Lock()
	defer s.mutex.Unlock()

	return s.conversations[conversationID]
}

// Persists all recorded data to the database atomically. The session must not
// be used after [RecordSession.Commit] returns.
//
// If there unfinished conversations, fails with [ErrUnfinishedConversations]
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
		_ = s.playbook.Close()
		return err
	}

	return s.playbook.Close()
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

	if err := s.playbook.Close(); err != nil && firstErr == nil {
		firstErr = err
	}

	return firstErr
}

func (s *RecordSession) allocateNewConversationID() types.ConversationID {
	return types.ConversationID(s.lastConversationID.Add(1))
}

func (s *RecordSession) deleteConversation(conversationID types.ConversationID) {
	s.mutex.Lock()
	defer s.mutex.Unlock()

	delete(s.conversations, conversationID)
}

func (s *RecordSession) writeChunk(chunk database.Chunk) error {
	s.mutex.Lock()
	defer s.mutex.Unlock()

	chunk.SequenceNumber = s.lastSequenceNumber + 1

	err := s.tx.AddChunk(s.ctx, chunk)
	if err != nil {
		return err
	}

	s.lastSequenceNumber = chunk.SequenceNumber

	return nil
}
