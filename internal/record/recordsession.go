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
// streams with [RecordSession.StartNewStream].
//
// [RecordSession] is safe for concurrent use.
type RecordSession struct {
	ctx                context.Context
	mutex              sync.Mutex
	chunkdb            *database.ChunkDatabase
	tx                 *database.ChunkDatabaseTx
	lastSequenceNumber int64
	lastMsgID          atomic.Int64
	lastStreamID atomic.Int64
	chunkSize          int

	streams map[int64]*Stream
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
		streams: make(map[int64]*Stream),
	}, nil
}

// Start recording a new stream. Returns a [Stream] instance, which
// allows recording individual messages. All chunks of the stream will have
// label set to the provided value.
func (s *RecordSession) StartNewStream(label string) *Stream {
	streamID := s.allocateNewStreamID()
	stream := Stream{
		id:        streamID,
		label:     label,
		chunkSize: s.chunkSize,
		session:   s,
		messages:  make(map[int64]*Message),
	}

	s.mutex.Lock()
	defer s.mutex.Unlock()

	s.streams[streamID] = &stream

	return &stream
}

// Get an instance of [Stream] for the given stream ID. If the
// instance is not found, returns nil.
func (s *RecordSession) GetStream(streamID int64) *Stream {
	s.mutex.Lock()
	defer s.mutex.Unlock()

	return s.streams[streamID]
}

// Persists all recorded data to the database atomically. The session must not
// be used after [RecordSession.Commit] returns.
//
// Returns a database error if the transaction or database file cannot be
// closed.
func (s *RecordSession) Commit() error {
	s.mutex.Lock()
	defer s.mutex.Unlock()

	if len(s.streams) != 0 {
		return fmt.Errorf("cannot save playbook: %w", ErrUnfinishedStreams)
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

	for streamID, stream := range s.streams {
		if err := stream.Close(); err != nil && firstErr == nil {
			firstErr = err
		}

		delete(s.streams, streamID)
	}

	if err := s.tx.Rollback(); err != nil && firstErr == nil {
		firstErr = err
	}

	if err := s.chunkdb.Close(); err != nil && firstErr == nil {
		firstErr = err
	}

	return firstErr
}

func (s *RecordSession) allocateNewStreamID() int64 {
	return s.lastStreamID.Add(1)
}

func (s *RecordSession) allocateNewMsgID() int64 {
	return s.lastMsgID.Add(1)
}

func (s *RecordSession) deleteMessage(streamID int64, msgID int64) error {
	s.mutex.Lock()
	defer s.mutex.Unlock()

	err := s.tx.DeleteMessage(s.ctx, streamID, msgID)
	if err != nil {
		return err
	}

	return nil
}

func (s *RecordSession) finalizeStream(stream *Stream) error {
	s.mutex.Lock()
	defer s.mutex.Unlock()

	stream.mutex.Lock()
	defer stream.mutex.Unlock()

	if stream.currentMessage != nil {
		return fmt.Errorf("cannot finalize stream: %w", ErrUnfinishedMessage)
	}

	if err := s.tx.FinalizeStream(s.ctx, stream.id); err != nil {
		return err
	}

	stream.finalized = true
	delete(s.streams, stream.id)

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
