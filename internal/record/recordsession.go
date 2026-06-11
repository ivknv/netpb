package record

import (
	"context"
	"sync"

	"github.com/ivknv/netpb/internal/database"
)

// [RecordSession] manages a single recording session. All recorded data is
// written atomically: everything is staged in a transaction until
// [RecordSession.Commit] or [RecordSession.Rollback] is called.
//
// Use [OpenRecordSession] to create a new session. Within a session, create
// conversations with [RecordSession.NewConversation], then record data flows
// via [RecordSession.MakeFlowWriter]. Each flow belongs to exactly one
// conversation and has a single sender-receiver pair.
//
// [RecordSession] is safe for concurrent use.
type RecordSession struct {
	ctx                context.Context
	chunkdb            *database.ChunkDatabase
	tx                 *database.ChunkDatabaseTx
	lastSequenceNumber int64
	lastFlowID         int64
	lastConversationID int64
	chunkSize          int
	mutex              sync.Mutex
}

type recordSessionFlowWriterOutput struct {
	session *RecordSession
}

func (o *recordSessionFlowWriterOutput) WriteChunk(chunk database.Chunk) error {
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

func (o *recordSessionFlowWriterOutput) Close() error {
	return nil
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
// in the database. Larger values may reduce the number of chunks per flow but
// also lead to more buffering - interleaving will become more coarse, flow
// matching during replay may also require more buffering as a result.
//
// Returns a database error if the database cannot be opened, a transaction
// cannot be started, or the schema cannot be created.
func OpenRecordSession(ctx context.Context, dbPath string, chunkSize int) (*RecordSession, error) {
	db, err := database.OpenChunkDatabase(ctx, dbPath, chunkSize)
	if err != nil {
		return nil, err
	}

	tx, err := db.Begin()
	if err != nil {
		db.Close()
		return nil, err
	}

	if err := tx.Create(ctx); err != nil {
		tx.Rollback()
		db.Close()
		return nil, err
	}

	return &RecordSession{
		ctx:       ctx,
		chunkdb:   db,
		tx:        tx,
		chunkSize: chunkSize,
	}, nil
}

// Allocates a new conversation ID within the session.
// The returned ID is unique for this session and monotonically increasing.
func (s *RecordSession) NewConversation() int64 {
	s.mutex.Lock()
	defer s.mutex.Unlock()

	s.lastConversationID++

	return s.lastConversationID
}

// Marks the conversation's last chunk as the end of the conversation. It is
// safe to call multiple times for the same conversation.
//
// Returns a database error if the update fails.
func (s *RecordSession) EndConversation(conversationID int64) error {
	s.mutex.Lock()
	defer s.mutex.Unlock()

	return s.tx.EndConversation(s.ctx, conversationID)
}

// Allocates a new flow ID within the session. The returned ID is unique for
// this session and monotonically increasing.
func (s *RecordSession) NewFlow() int64 {
	s.mutex.Lock()
	defer s.mutex.Unlock()

	s.lastFlowID++

	return s.lastFlowID
}

// Creates a [FlowWriter] for recording a single flow. Written data is
// automatically split into chunks of the session's chunk size, hashed with
// xxh3, and staged in the session transaction.
//
// flowHeaders specifies the conversation, roles, and whether this is the first
// flow with the conversation. The FlowID must correspond to a value previously
// returned by [RecordSession.NewFlow].
func (s *RecordSession) MakeFlowWriter(flowHeaders database.FlowHeaders) *FlowWriter {
	s.mutex.Lock()
	defer s.mutex.Unlock()

	return NewFlowWriter(
		&recordSessionFlowWriterOutput{session: s},
		flowHeaders,
		s.chunkSize,
	)
}

// Persists all recorded data to the database atomically. The session must not
// be used after [RecordSession.Commit] returns.
//
// Returns a database error if the transaction or database file cannot be
// closed.
func (s *RecordSession) Commit() error {
	s.mutex.Lock()
	defer s.mutex.Unlock()

	if err := s.tx.Commit(); err != nil {
		s.chunkdb.Close()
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

	if err := s.tx.Rollback(); err != nil {
		s.chunkdb.Close()
		return err
	}

	return s.chunkdb.Close()
}
