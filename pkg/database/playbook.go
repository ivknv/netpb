package database

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"iter"

	"github.com/ivknv/netpb/pkg/types"
	sqlite "modernc.org/sqlite"
	sqlitelib "modernc.org/sqlite/lib"
)

// ErrCannotOpen is returned by [OpenPlaybook] when the database cannot be opened.
var ErrCannotOpen = errors.New("cannot open database")

// ErrConflict is returned by [OpenPlaybook] when attempting to create a new
// database but it already exists and is not empty or has conflicting
// metadata.
var ErrConflict = errors.New("database cannot be overwritten")

// Playbook provides read and write access to a recorded session stored
// in a SQLite database. Use [OpenPlaybook] to open an existing database
// or create a new one.
//
// [Playbook] is safe for concurrent use, but transactions
// ([PlaybookTx]) are not.
type Playbook struct {
	chunkSize int

	db *sql.DB

	addChunkQuery                                addChunkQuery
	getAllChunksQuery                            getAllChunksQuery
	getFinalSequenceNumberQuery                  getFinalSequenceNumberQuery
	getConversationChunksQuery                   getConversationChunksQuery
	identifyChunkByContentQuery                  identifyChunkByContentQuery
	identifyChunkByContentAndConversationIDQuery identifyChunkByContentAndConversationIDQuery
	identifyNextChunkByDirectionQuery            identifyNextChunkByDirectionQuery
	getChunkQuery                                getChunkQuery
	getChunkCountQuery                           getChunkCountQuery
}

// PlaybookTx is a database transaction. All read and write operations
// on chunks happen within a transaction.
//
// [PlaybookTx] is not safe for concurrent use.
type PlaybookTx struct {
	pb *Playbook
	tx *sql.Tx
}

// Chunk represents a single fixed-size data unit within a message. Every
// chunk carries a rolling hash of all data up to and including this chunk in
// the stream, enabling chunk matching during replay.
//
// If the chunk has EndOfMessage set to true, it may be shorter than the
// configured chunk size.
type Chunk struct {
	SequenceNumber    types.SequenceNumber // Monotonically increasing global sequence number
	ConversationID    types.ConversationID // ID of the associated conversation
	Slot              types.Slot           // Stream's slot number
	MsgNumber         int64                // Zero-based message index within the stream
	ChunkNumber       int64                // Zero-based index within the message
	Sender            types.Sender         // String that identifies the sender peer of this chunk/message
	Receiver          types.Receiver       // String that identifies the receiver peer of this chunk/message
	Data              string               // Data that is carried by the chunk
	HashSoFar         string               // hex-encoded 128-bit rolling hash of all data in the stream up to this chunk
	PreviousHash      string               // Hash of the previous chunk (or empty string if there is no previous chunk)
	EndOfMessage      bool                 // True if this is the last chunk in the message
	EndOfStream       bool                 // True if this is the last message of the stream
	EndOfConversation bool                 // True if this is the last message of the conversation
}

// Equal compares two [Chunk] instances for equality. Returns true if all
// fields are equal.
func (c Chunk) Equal(other Chunk) bool {
	return c.SequenceNumber == other.SequenceNumber &&
		c.ConversationID == other.ConversationID &&
		c.Slot == other.Slot &&
		c.ChunkNumber == other.ChunkNumber &&
		c.Sender == other.Sender &&
		c.Receiver == other.Receiver &&
		c.Data == other.Data &&
		c.HashSoFar == other.HashSoFar &&
		c.PreviousHash == other.PreviousHash &&
		c.MsgNumber == other.MsgNumber &&
		c.EndOfMessage == other.EndOfMessage &&
		c.EndOfStream == other.EndOfStream &&
		c.EndOfConversation == other.EndOfConversation
}

// ContentSignature is a signature used to match streams based on the rolling
// hash, which represents the stream's state at a particular point.
type ContentSignature struct {
	MinSequenceNumber types.SequenceNumber // Minimum sequence number to match
	ConversationID    types.ConversationID // Conversation ID to match (ignored if set to 0)
	HashSoFar         string               // Hex-encoded rolling hash up to the current chunk to match
}

// DirectionSignature is a signature used to match the next message based on
// slot number, sender, receiver and the hash of a previous chunk.
type DirectionSignature struct {
	MinSequenceNumber types.SequenceNumber // Minimum sequence number to match
	Slot              types.Slot           // Chunk's stream slot number
	PreviousHash      string               // Hex-encoded rolling hash of the previous chunk to match
	Sender            types.Sender         // Exact sender string to match
	Receiver          types.Receiver       // Exact receiver string to match
}

func checkIfMetadataExists(ctx context.Context, db *sql.DB) (bool, error) {
	rows, err := db.QueryContext(ctx, `SELECT 1 FROM sqlite_schema WHERE type='table' AND name='metadata' LIMIT 1;`)
	if err != nil {
		return false, err
	}
	defer func() { _ = rows.Close() }()

	if rows.Next() {
		var exists bool
		if err := rows.Scan(&exists); err != nil {
			return false, err
		}

		return exists, nil
	}

	return false, rows.Err()
}

func getChunkSizeFromMetadata(ctx context.Context, db *sql.DB) (int, error) {
	rows, err := db.QueryContext(ctx, `SELECT value FROM metadata WHERE key='chunkSize' LIMIT 1;`)
	if err != nil {
		return 0, err
	}
	defer func() { _ = rows.Close() }()

	if rows.Next() {
		var chunkSize int
		if err := rows.Scan(&chunkSize); err != nil {
			return 0, err
		}

		return chunkSize, nil
	}

	return 0, rows.Err()
}

func checkIfEmpty(ctx context.Context, db *sql.DB) (bool, error) {
	rows, err := db.QueryContext(ctx, `SELECT COUNT(seqnum) FROM chunks;`)
	if err != nil {
		return false, err
	}
	defer func() { _ = rows.Close() }()

	if rows.Next() {
		var count int
		if err := rows.Scan(&count); err != nil {
			return false, err
		}

		return count == 0, nil
	}

	return false, rows.Err()
}

// OpenPlaybook opens a SQLite database at the given path. If the database
// already contains chunk metadata, the chunk size from that metadata is used
// instead of defaultChunkSize. Otherwise, defaultChunkSize is stored in the
// metadata for subsequent sessions. If create is true, the database tables
// will be created after opening.
//
// Possible errors:
//   - [ErrCannotOpen] if the database cannot be opened, returns [ErrCannotOpen]
//   - [ErrConflict] if the requested chunk size doesn't match the existing value or
//     if create is true and overwrite is false but the database is not empty.
//     Other errors are returned unchanged.
func OpenPlaybook(
	ctx context.Context,
	path string,
	defaultChunkSize int,
	create bool,
	overwrite bool,
) (*Playbook, error) {
	d := Playbook{chunkSize: defaultChunkSize}

	db, err := sql.Open("sqlite", path)
	if err != nil {
		return nil, err
	}

	db.SetMaxIdleConns(50)

	err = db.PingContext(ctx)
	if err != nil {
		_ = db.Close()

		if sqliteErr, ok := err.(*sqlite.Error); ok {
			if sqliteErr.Code() == sqlitelib.SQLITE_CANTOPEN {
				return nil, fmt.Errorf("%w: %w", ErrCannotOpen, err)
			}
		}

		return nil, err
	}

	metadataExists, err := checkIfMetadataExists(ctx, db)
	if err != nil {
		_ = db.Close()
		return nil, err
	}

	if metadataExists {
		chunkSize, err := getChunkSizeFromMetadata(ctx, db)
		if err != nil {
			_ = db.Close()
			return nil, err
		}

		if chunkSize != defaultChunkSize && create {
			_ = db.Close()
			return nil, fmt.Errorf(
				"%w: existing chunk size (%v) doesn't match requested (%v)",
				ErrConflict,
				chunkSize,
				defaultChunkSize,
			)
		}

		d.chunkSize = chunkSize
	}

	d.db = db

	if create {
		if err := d.create(ctx); err != nil {
			_ = d.Close()
			return nil, err
		}

		if !overwrite {
			empty, err := checkIfEmpty(ctx, db)
			if err != nil {
				_ = d.Close()
				return nil, err
			}

			if !empty {
				_ = d.Close()
				return nil, fmt.Errorf("%w: database not empty", ErrConflict)
			}
		}
	}

	if err := d.prepare(ctx); err != nil {
		_ = d.Close()
		return nil, err
	}

	return &d, nil
}

func (d *Playbook) prepare(ctx context.Context) error {
	if err := d.addChunkQuery.Prepare(ctx, d.db); err != nil {
		return err
	}

	if err := d.identifyChunkByContentQuery.Prepare(ctx, d.db); err != nil {
		return err
	}

	if err := d.identifyChunkByContentAndConversationIDQuery.Prepare(ctx, d.db); err != nil {
		return err
	}

	if err := d.identifyNextChunkByDirectionQuery.Prepare(ctx, d.db); err != nil {
		return err
	}

	if err := d.getAllChunksQuery.Prepare(ctx, d.db); err != nil {
		return err
	}

	if err := d.getConversationChunksQuery.Prepare(ctx, d.db); err != nil {
		return err
	}

	if err := d.getChunkQuery.Prepare(ctx, d.db); err != nil {
		return err
	}

	if err := d.getChunkCountQuery.Prepare(ctx, d.db); err != nil {
		return err
	}

	if err := d.getFinalSequenceNumberQuery.Prepare(ctx, d.db); err != nil {
		return err
	}

	return nil
}

// ChunkSize returns the chunk size that is used by the playbook.
func (d *Playbook) ChunkSize() int {
	return d.chunkSize
}

// Begin starts a new transaction on the database. All chunk read and write
// operations must be performed within a transaction.
//
// The caller must call either [PlaybookTx.Commit] or
// [PlaybookTx.Rollback] when done.
//
// Returns a database error if a transaction cannot be started.
func (d *Playbook) Begin() (tx *PlaybookTx, err error) {
	tx = &PlaybookTx{pb: d}
	tx.tx, err = d.db.Begin()
	if err != nil {
		return nil, err
	}

	return tx, nil
}

// UseTx is a utility method that runs the specified function inside a
// transaction. Returns the result of calling f. The transaction is
// automatically rolled back after the function returns.
func (d *Playbook) UseTx(f func(tx *PlaybookTx) (any, error)) (any, error) {
	tx, err := d.Begin()
	if err != nil {
		return nil, err
	}

	defer func() { _ = tx.Rollback() }()

	return f(tx)
}

func (d *Playbook) closeQueries() error {
	if err := d.addChunkQuery.Close(); err != nil {
		return err
	}

	if err := d.identifyChunkByContentQuery.Close(); err != nil {
		return err
	}

	if err := d.identifyChunkByContentAndConversationIDQuery.Close(); err != nil {
		return err
	}

	if err := d.identifyNextChunkByDirectionQuery.Close(); err != nil {
		return err
	}

	if err := d.getAllChunksQuery.Close(); err != nil {
		return err
	}

	if err := d.getConversationChunksQuery.Close(); err != nil {
		return err
	}

	if err := d.getChunkQuery.Close(); err != nil {
		return err
	}

	if err := d.getChunkCountQuery.Close(); err != nil {
		return err
	}

	if err := d.getFinalSequenceNumberQuery.Close(); err != nil {
		return err
	}

	return nil
}

// Commit closes all prepared statements and commits the transaction.
// After Commit returns, the transaction must not be used.
//
// Returns an error if a statement cannot be closed or the commit fails.
func (tx *PlaybookTx) Commit() error {
	if tx.tx != nil {
		if err := tx.tx.Commit(); err != nil {
			return err
		}

		tx.tx = nil
	}

	return nil
}

// Rollback closes all prepared statements and rolls back the transaction.
// After Rollback returns, the transaction must not be used.
//
// Returns an error if a statement cannot be closed or the rollback fails.
func (tx *PlaybookTx) Rollback() error {
	if tx.tx != nil {
		if err := tx.tx.Rollback(); err != nil {
			return err
		}

		tx.tx = nil
	}

	return nil
}

// Close closes the database connection. After [Playbook.Close] returns,
// the database must not be used.
//
// Returns a database error if the underlying connection cannot be closed.
func (d *Playbook) Close() error {
	if d.db == nil {
		return nil
	}

	firstErr := d.closeQueries()

	if err := d.db.Close(); err != nil && firstErr == nil {
		firstErr = err
	}

	d.db = nil

	return firstErr
}

func (d *Playbook) create(ctx context.Context) error {
	_, err := d.db.ExecContext(ctx, fmt.Sprintf(`
	CREATE TABLE IF NOT EXISTS chunks(
		seqnum      INTEGER PRIMARY KEY NOT NULL CHECK(seqnum >= 1),
		convid      INTEGER             NOT NULL,
		slot        INTEGER             NOT NULL,
		chunknum    INTEGER             NOT NULL CHECK(chunknum >= 0),
		sender      TEXT                NOT NULL,
		receiver    TEXT                NOT NULL,
		data        BLOB                NOT NULL CHECK(length(data) == %d OR (length(data) <= %d AND endofmsg == 1)),
		hash        TEXT                NOT NULL CHECK(length(hash) == 32),
		prevhash    TEXT                NOT NULL CHECK(length(prevhash) == 0 OR length(prevhash) == 32),
		endofmsg    INTEGER             NOT NULL CHECK(endofmsg IN (0, 1)),
		msgnum      INTEGER             NOT NULL CHECK(msgnum >= 0),
		endofstream INTEGER             NOT NULL CHECK(endofstream IN (0, 1)),
		endofconv   INTEGER             NOT NULL CHECK(endofconv IN (0, 1))
	);

	CREATE INDEX IF NOT EXISTS conversation_index ON chunks(convid ASC, seqnum ASC);
	CREATE INDEX IF NOT EXISTS content_signature_index ON chunks(
		hash,
		seqnum ASC
	);

	CREATE INDEX IF NOT EXISTS conversation_content_signature_index ON chunks(
		hash,
		convid,
		seqnum ASC
	);

	CREATE INDEX IF NOT EXISTS direction_signature_index ON chunks(
		slot,
		sender,
		receiver,
		prevhash,
		seqnum ASC
	);

	CREATE TABLE IF NOT EXISTS metadata(key TEXT PRIMARY KEY, value BLOB);
	INSERT OR IGNORE INTO metadata(key, value) VALUES("chunkSize", %d);
	`, d.chunkSize, d.chunkSize, d.chunkSize))
	return err
}

// AddChunk inserts a single chunk into the database. The chunk data must
// satisfy the schema constraints: data length must equal to the configured
// chunk size (unless [Chunk.EndOfMessage] is true, in which case it may be
// smaller), [Chunk.HashSoFar] and [Chunk.PreviousHash] must be exactly 32
// characters.
func (tx *PlaybookTx) AddChunk(ctx context.Context, chunk Chunk) error {
	if err := tx.pb.addChunkQuery.Exec(ctx, tx.tx, chunk); err != nil {
		return err
	}

	return nil
}

// MatchByContent queries the database for a recorded chunk matching the
// specified rolling hash. It searches chunks with matching rolling hash that
// represents stream state at that chunk. It also filters by minimum sequence
// number and by conversation ID (if it's not 0). Results are sorted by
// sequence number in ascending order.
//
// Returns an iterator of matching chunks.
func (tx *PlaybookTx) MatchByContent(ctx context.Context, sig ContentSignature) iter.Seq2[*Chunk, error] {
	if sig.ConversationID != 0 {
		return tx.pb.identifyChunkByContentAndConversationIDQuery.Many(ctx, tx.tx, sig)
	} else {
		return tx.pb.identifyChunkByContentQuery.Many(ctx, tx.tx, sig)
	}
}

// MatchByDirection queries the database for the first message chunk
// matching the given signature. Results are sorted by sequence number in
// ascending order.
//
// Returns an iterator of matching chunks.
func (tx *PlaybookTx) MatchByDirection(ctx context.Context, sig DirectionSignature) iter.Seq2[*Chunk, error] {
	return tx.pb.identifyNextChunkByDirectionQuery.Many(ctx, tx.tx, sig)
}

// GetAllChunks reads all chunks from the database in sequence order.
func (tx *PlaybookTx) GetAllChunks(ctx context.Context) iter.Seq2[*Chunk, error] {
	return tx.pb.getAllChunksQuery.Many(ctx, tx.tx)
}

// GetConversationChunks reads conversation chunks from the database in
// sequence order.
func (tx *PlaybookTx) GetConversationChunks(ctx context.Context, conversationID types.ConversationID) iter.Seq2[*Chunk, error] {
	return tx.pb.getConversationChunksQuery.Many(ctx, tx.tx, conversationID)
}

// GetChunk queries a single chunk by its sequence number. Returns the matching
// chunk on success, or nil with no error if no chunk has the given sequence
// number.
func (tx *PlaybookTx) GetChunk(ctx context.Context, sequenceNumber types.SequenceNumber) (*Chunk, error) {
	return tx.pb.getChunkQuery.One(ctx, tx.tx, sequenceNumber)
}

// GetChunkCount returns the total number of chunks in the database.
func (tx *PlaybookTx) GetChunkCount(ctx context.Context) (int64, error) {
	return tx.pb.getChunkCountQuery.One(ctx, tx.tx)
}

// GetFinalSequenceNumber returns the final (maximum) sequence number in the
// database. If there are no chunks at all, returns 0.
func (tx *PlaybookTx) GetFinalSequenceNumber(ctx context.Context) (types.SequenceNumber, error) {
	return tx.pb.getFinalSequenceNumberQuery.One(ctx, tx.tx)
}
