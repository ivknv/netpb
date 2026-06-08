package record

import (
	"context"
	"sync"

	"github.com/ivknv/netpb/internal/database"
)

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

func OpenRecordSession(ctx context.Context, dbPath string, chunkSize int) (*RecordSession, error) {
	db, err := database.OpenChunkDatabase(ctx, dbPath, chunkSize)
	if err != nil {
		return nil, err
	}

	tx, err := db.Begin(ctx)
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

func (s *RecordSession) NewConversation() int64 {
	s.mutex.Lock()
	defer s.mutex.Unlock()

	s.lastConversationID++

	return s.lastConversationID
}

func (s *RecordSession) EndConversation(conversationID int64) error {
	s.mutex.Lock()
	defer s.mutex.Unlock()

	return s.tx.EndConversation(s.ctx, conversationID)
}

func (s *RecordSession) NewFlow() int64 {
	s.mutex.Lock()
	defer s.mutex.Unlock()

	s.lastFlowID++

	return s.lastFlowID
}

func (s *RecordSession) MakeFlowWriter(flowHeaders database.FlowHeaders) *FlowWriter {
	s.mutex.Lock()
	defer s.mutex.Unlock()

	return NewFlowWriter(
		&recordSessionFlowWriterOutput{session: s},
		flowHeaders,
		s.chunkSize,
	)
}

func (s *RecordSession) Commit() error {
	s.mutex.Lock()
	defer s.mutex.Unlock()

	if err := s.tx.Commit(); err != nil {
		s.chunkdb.Close()
		return err
	}

	return s.chunkdb.Close()
}

func (s *RecordSession) Rollback() error {
	s.mutex.Lock()
	defer s.mutex.Unlock()

	if err := s.tx.Rollback(); err != nil {
		s.chunkdb.Close()
		return err
	}

	return s.chunkdb.Close()
}
