package sqlite

import (
	"context"
	"errors"
	"fmt"
	"sync"

	"github.com/ivknv/netpb/pkg/database"
	"github.com/ivknv/netpb/pkg/playbookstore"
	"github.com/ivknv/netpb/pkg/types"
)

var _ playbookstore.RecordOutput = (*SQLiteRecordOutput)(nil)

// SQLiteRecordOutput is an implementation of [RecordOutput] that uses a SQLite
// database as storage.
type SQLiteRecordOutput struct {
	mutex     sync.Mutex
	db        *database.Playbook
	tx        *database.PlaybookTx
	txActive  bool
	chunkSize int
}

// NewSQLiteRecordOutput creates an instance of [SQLiteRecordOutput] with
// specified chunk size by creating a new SQLite database located at dsnURI,
// which must be a valid writable SQLite URI (e.g., "file:/path/to/session.db?mode=rwc").
//
// Possible errors:
//   - [ErrCannotCreatePlaybook] if the playbook cannot be created.
//   - Context errors.
//
// Provided context is only used for this call, it's not stored.
func NewSQLiteRecordOutput(ctx context.Context, dsnURI string, chunkSize int) (*SQLiteRecordOutput, error) {
	db, err := database.OpenPlaybook(ctx, dsnURI, chunkSize, true, false)
	if err != nil {
		if errors.Is(err, database.ErrConflict) {
			return nil, fmt.Errorf("%w: %v", playbookstore.ErrCannotCreatePlaybook, err)
		}

		return nil, err
	}

	tx, err := db.Begin()
	if err != nil {
		_ = db.Close()
		return nil, err
	}

	return &SQLiteRecordOutput{db: db, tx: tx, txActive: true, chunkSize: chunkSize}, nil
}

func (w *SQLiteRecordOutput) WriteChunk(ctx context.Context, chunk types.Chunk) error {
	w.mutex.Lock()
	defer w.mutex.Unlock()

	return w.tx.AddChunk(ctx, chunk)
}

func (w *SQLiteRecordOutput) ChunkSize() int {
	return w.chunkSize
}

func (w *SQLiteRecordOutput) Close() (firstErr error) {
	w.mutex.Lock()
	defer w.mutex.Unlock()

	if w.txActive {
		firstErr = w.tx.Rollback()
		if firstErr == nil {
			w.txActive = false
		}
	}

	if err := w.db.Close(); err != nil && firstErr == nil {
		firstErr = err
	}

	return firstErr
}

func (w *SQLiteRecordOutput) Save() error {
	w.mutex.Lock()
	defer w.mutex.Unlock()

	if err := w.tx.Commit(); err != nil {
		return err
	}

	w.txActive = false
	return nil
}
