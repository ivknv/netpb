package sqlite

import (
	"context"
	"errors"
	"fmt"
	"iter"

	"github.com/ivknv/netpb/pkg/database"
	"github.com/ivknv/netpb/pkg/playbookstore"
	"github.com/ivknv/netpb/pkg/replay/broker"
	"github.com/ivknv/netpb/pkg/types"
)

var _ playbookstore.ReplayInput = (*SQLiteReplayInput)(nil)

// SQLiteReplayInput is an implementation of [ReplayInput] interface that uses
// a SQLite database as a storage.
type SQLiteReplayInput struct {
	db *database.Playbook
}

// NewSQLiteReplayInput creates an instance of [SQLiteReplayInput] by loading
// an existing SQLite database located at dsnURI, which must be a valid
// readable SQLite URI (e.g., "file:/path/to/session.db?mode=ro").
//
// Provided context is only used for this call, it's not stored.
//
// Possible errors:
//   - [ErrCannotOpenPlaybook] if the playbook cannot be opened (e.g. not found).
//   - Context errors.
func NewSQLiteReplayInput(ctx context.Context, dsnURI string) (*SQLiteReplayInput, error) {
	db, err := database.OpenPlaybook(ctx, dsnURI, 0, false, false)
	if err != nil {
		if errors.Is(err, database.ErrCannotOpen) {
			return nil, fmt.Errorf("%w: %v", playbookstore.ErrCannotOpenPlaybook, err)
		}

		return nil, err
	}

	return &SQLiteReplayInput{db: db}, nil
}

func (i *SQLiteReplayInput) ChunkSize() int {
	return i.db.ChunkSize()
}

func (i *SQLiteReplayInput) GetFinalSequenceNumber(ctx context.Context) (types.SequenceNumber, error) {
	tx, err := i.db.Begin()
	if err != nil {
		return 0, err
	}
	defer func() { _ = tx.Rollback() }()

	return tx.GetFinalSequenceNumber(ctx)
}

func (i *SQLiteReplayInput) GetAllChunks(ctx context.Context) iter.Seq2[*types.Chunk, error] {
	return func(yield func(*types.Chunk, error) bool) {
		tx, err := i.db.Begin()
		if err != nil {
			_ = yield(nil, err)
			return
		}
		defer func() { _ = tx.Rollback() }()

		tx.GetAllChunks(ctx)(yield)
	}
}

func (i *SQLiteReplayInput) QueryChunk(
	ctx context.Context,
	currentHashes map[types.Slot]string,
	minSequenceNumber types.SequenceNumber,
	trigger broker.SubscriptionTrigger,
) (*types.Chunk, error) {
	tx, err := i.db.Begin()
	if err != nil {
		return nil, err
	}
	defer func() { _ = tx.Rollback() }()

	var chunks iter.Seq2[*types.Chunk, error]
	if len(trigger.Hash) != 0 {
		chunks = tx.MatchByContent(
			ctx,
			database.ContentSignature{
				MinSequenceNumber: minSequenceNumber,
				Hash:              trigger.Hash,
			},
		)
	} else {
		chunks = tx.MatchByDirection(
			ctx,
			database.DirectionSignature{
				MinSequenceNumber: minSequenceNumber,
				PreviousHash:      currentHashes[trigger.Slot],
				Slot:              trigger.Slot,
				Sender:            trigger.Sender,
				Receiver:          trigger.Receiver,
			},
		)
	}

	needStateCheck := len(currentHashes) > 1 || (len(currentHashes) == 1 && currentHashes[trigger.Slot] == "")

	for chunk, err := range chunks {
		if err != nil {
			return nil, err
		}

		// Avoid clearly unnecessary database queries
		if needStateCheck {
			ok, err := i.CheckConversationState(ctx, chunk.ConversationID, currentHashes)
			if err != nil {
				return nil, err
			}

			if !ok {
				continue
			}
		}

		return chunk, nil
	}

	return nil, nil
}

func (i *SQLiteReplayInput) QueryConversation(
	ctx context.Context,
	conversationID types.ConversationID,
) iter.Seq2[*types.Chunk, error] {
	return func(yield func(*types.Chunk, error) bool) {
		tx, err := i.db.Begin()
		if err != nil {
			_ = yield(nil, err)
			return
		}
		defer func() { _ = tx.Rollback() }()

		for chunk, err := range tx.GetConversationChunks(ctx, conversationID) {
			if !yield(chunk, err) {
				return
			}
		}
	}
}

func (i *SQLiteReplayInput) CheckConversationState(
	ctx context.Context,
	conversationID types.ConversationID,
	currentHashes map[types.Slot]string,
) (bool, error) {
	tx, err := i.db.Begin()
	if err != nil {
		return false, err
	}
	defer func() { _ = tx.Rollback() }()

	for _, hash := range currentHashes {
		if hash == "" {
			continue
		}

		sig := database.ContentSignature{ConversationID: conversationID, Hash: hash}
		found := false
		for _, err := range tx.MatchByContent(ctx, sig) {
			if err != nil {
				return false, err
			}

			found = true
			break
		}

		if !found {
			return false, nil
		}
	}

	return true, nil
}

func (i *SQLiteReplayInput) Close() error {
	return i.db.Close()
}
