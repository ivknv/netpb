package sqlite

import (
	"context"
	"fmt"
	"net/url"
	"path"
	"strings"

	"github.com/ivknv/netpb/pkg/playbookstore"
	"github.com/ivknv/netpb/pkg/types"
)

var _ playbookstore.PlaybookStore = (*SQLitePlaybookStore)(nil)

// SQLitePlaybookStore is an implementation of [PlaybookStore] that provides
// access for SQLite-backed playbooks stored in a filesystem directory.
type SQLitePlaybookStore struct {
	baseDirectory string
}

// NewSQLitePlaybookStore creates a new [SQLitePlaybookStore] instance with
// baseDirectory as the base directory where playbooks will be stored/loaded
// from.
func NewSQLitePlaybookStore(baseDirectory string) *SQLitePlaybookStore {
	return &SQLitePlaybookStore{baseDirectory: baseDirectory}
}

func (s *SQLitePlaybookStore) OpenForReplay(ctx context.Context, name types.PlaybookName) (playbookstore.ReplayInput, error) {
	if !validatePlaybookName(name) {
		return nil, playbookstore.ErrInvalidPlaybookName
	}

	dbPath := path.Join(s.baseDirectory, string(name))
	dbUri := fmt.Sprintf(
		"file:%s?mode=ro&_pragma=journal_mode(WAL)&_pragma=synchronous(normal)",
		url.QueryEscape(dbPath),
	)

	return NewSQLiteReplayInput(ctx, dbUri)
}

func (s *SQLitePlaybookStore) OpenForRecording(
	ctx context.Context,
	name types.PlaybookName,
	chunkSize int,
) (playbookstore.RecordOutput, error) {
	if !validatePlaybookName(name) {
		return nil, playbookstore.ErrInvalidPlaybookName
	}

	dbPath := path.Join(s.baseDirectory, string(name))
	dbUri := fmt.Sprintf(
		"file:%s?mode=rwc&_pragma=journal_mode(WAL)&_pragma=synchronous(normal)",
		url.QueryEscape(dbPath),
	)

	return NewSQLiteRecordOutput(ctx, dbUri, chunkSize)
}

func validatePlaybookName(playbookName types.PlaybookName) bool {
	if len(playbookName) == 0 ||
		strings.Contains(string(playbookName), "/") ||
		strings.Contains(string(playbookName), "\\") ||
		playbookName == ".." ||
		playbookName == "." {
		return false
	}

	return true
}
