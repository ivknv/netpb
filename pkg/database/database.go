package database

import (
	"bytes"
	"context"
	"database/sql"
	"errors"
	"fmt"
	"runtime/debug"

	sqlite "modernc.org/sqlite"
	sqlitelib "modernc.org/sqlite/lib"
)

// [ErrMessageIsAmbiguous] is returned when a query matches more than one
// recorded message. This occurs when two streams start with identical
// data and more information is needed to disambiguate.
var ErrMessageIsAmbiguous = errors.New("there are multiple matching messages")

// Returned by [ChunkDatabaseTx.GetMessageLength] when a message is not found
var ErrMessageNotFound = errors.New("message not found")

// Returned by [OpenChunkDatabase] when database cannot be opened.
var ErrCannotOpen = errors.New("cannot open database")

// [ChunkDatabase] provides read and write access to a recorded session stored
// in a SQLite database. Use [OpenChunkDatabase] to open an existing database
// or create a new one.
//
// [ChunkDatabase] is safe for concurrent use, but transactions
// ([ChunkDatabaseTx]) are not.
type ChunkDatabase struct {
	ChunkSize int

	db *sql.DB

	addChunkStmt                 *sql.Stmt
	finalizeMessageStmt          *sql.Stmt
	deleteMessageStmt            *sql.Stmt
	backfillMessageInfoStmt      *sql.Stmt
	indexStreamMessagesStmt      *sql.Stmt
	getMessageLengthStmt         *sql.Stmt
	endStreamStmt                *sql.Stmt
	identifyOutgoingMsgBySigStmt *sql.Stmt
	identifyIncomingMsgBySigStmt *sql.Stmt
	identifyStreamByRoles        *sql.Stmt
	getAllChunksStmt             *sql.Stmt
	getChunkStmt                 *sql.Stmt
	getChunkCountStmt            *sql.Stmt
}

// [ChunkDatabaseTx] is a database transaction. All read and write operations
// on chunks happen within a transaction.
//
// [ChunkDatabaseTx] is not safe for concurrent use.
type ChunkDatabaseTx struct {
	chunkdb *ChunkDatabase

	tx *sql.Tx
}

// [Chunk] represents a single fixed-size data unit within a message. Every
// chunk carries a rolling hash of all data up to and including this chunk in
// the message, enabling message matching during replay.
//
// If the chunk has EndOfMessage set to true, it may be shorter than the
// configured chunk size.
type Chunk struct {
	SequenceNumber int64  // Monotonically increasing global sequence number
	StreamID       int64  // ID of the associated stream
	MsgID          int64  // ID of the associated message
	ChunkNumber    int64  // Zero-based index within the message
	Sender         string // String that identifies the sender peer of this chunk/message
	Receiver       string // String that identifies the receiver peer of this chunk/message
	Data           []byte // Data that is carried by the chunk
	HashSoFar      string // hex-encoded 128-bit rolling hash of all data up to this chunk
	EndOfMessage   bool   // True if this is the last chunk in the message
	MsgNumber      int64  // Message index within the stream
	EndOfStream    bool   // True if this is the last chunk of the stream
	Info           string // Additional information associated with the chunk
}

// ChunkOrError pairs a [Chunk] with a potential error, for use in
// streaming chunk retrieval via [ChunkDatabaseTx.GetAllChunks].
type ChunkOrError struct {
	Chunk *Chunk
	Err   error
}

// Compare two [Chunk] instances for equality. Returns true if all fields are
// equal. Slice members are compared by value.
func (c Chunk) Equal(other Chunk) bool {
	return c.SequenceNumber == other.SequenceNumber &&
		c.StreamID == other.StreamID &&
		c.MsgID == other.MsgID &&
		c.ChunkNumber == other.ChunkNumber &&
		c.Sender == other.Sender &&
		c.Receiver == other.Receiver &&
		bytes.Equal(c.Data, other.Data) &&
		c.HashSoFar == other.HashSoFar &&
		c.EndOfMessage == other.EndOfMessage &&
		c.EndOfStream == other.EndOfStream &&
		c.MsgNumber == other.MsgNumber &&
		c.Info == other.Info
}

// [OutgoingMessageSignature] is a query used to match an outgoing message
// (from protocol's agent perspective) against recorded chunks during replay.
// The signature combines the chunk number, sender/receiver roles, and the
// rolling hash of the data accumulated so far.
type OutgoingMessageSignature struct {
	MinSequenceNumber int64  // Minimum sequence number to match
	MinStreamID       int64  // Minimum stream ID to match
	ChunkNumber       int64  // Exact chunk number to match
	Sender            string // Exact sender string to match
	Receiver          string // Exact receiver string to match
	HashSoFar         string // Hex-encoded rolling hash up to the current chunk to match
	EndOfMessage      bool   // True if matched chunk must be final in the message
}

// [IncomingMessageSignature] is a query used to match an incoming messages
// against recorded chunks. Unlike [OutgoingMessageSignature], it matches by
// roles only — no hash is needed because incoming messages are identified
// by order, not content.
type IncomingMessageSignature struct {
	MinSequenceNumber int64  // Minimum sequence number to match
	MinStreamID       int64  // Minimum stream ID to match
	Sender            string // Exact sender string to match
	Receiver          string // Exact receiver string to match
}

// [AnyMessageSignature] is a query used to match the next stream (or
// rather its first message) based on roles. Unlike [IncomingMessageSignature],
// this one can match either incoming or outgoing messages. This is useful in
// cases when the protocol agent has no way of knowing of what the initial
// direction of the stream is supposed to be.
type AnyMessageSignature struct {
	MinSequenceNumber int64  // Minimum sequence number to match
	MinStreamID       int64  // Minimum stream ID to match
	AgentRole         string // Agent's role
	ServerRole        string // Server's role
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
			_ = db.Close()
			return 0, err
		}

		return chunkSize, nil
	}

	return 0, rows.Err()
}

// Opens a SQLite database at the given path. If the database already contains
// chunk metadata, the chunk size from that metadata is used instead of
// defaultChunkSize. Otherwise, defaultChunkSize is stored in the metadata for
// subsequent sessions. If create is true, the database tables will be created
// after opening.
//
// WAL journal mode and normal synchronous mode are configured automatically.
//
// If the database cannot be opened, returns [ErrCannotOpen]. If there's a
// different error, returns the it unchanged.
func OpenChunkDatabase(ctx context.Context, path string, defaultChunkSize int, create bool) (*ChunkDatabase, error) {
	d := ChunkDatabase{ChunkSize: defaultChunkSize}

	db, err := sql.Open("sqlite", path)
	if err != nil {
		return nil, err
	}

	_, err = db.Exec("PRAGMA journal_mode=WAL; PRAGMA synchronous=normal;")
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

		d.ChunkSize = chunkSize
	}

	d.db = db

	if create {
		if err := d.create(ctx); err != nil {
			_ = d.Close()
			return nil, err
		}
	}

	if err := d.prepare(ctx); err != nil {
		_ = d.Close()
		return nil, err
	}

	return &d, nil
}

func (d *ChunkDatabase) prepare(ctx context.Context) error {
	stmt, err := d.db.PrepareContext(ctx, `
	INSERT INTO chunks(
		seqnum, streamid, msgid, chunknum, sender, receiver, data, hash, endofmsg,
		msgnum, endofstream, info
	)
	VALUES(?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12);
	`)
	if err != nil {
		return err
	}

	d.addChunkStmt = stmt

	stmt, err = d.db.PrepareContext(ctx, `
	UPDATE chunks SET msghash=?1 WHERE msgid=?2;
	`)
	if err != nil {
		return err
	}

	d.finalizeMessageStmt = stmt

	stmt, err = d.db.PrepareContext(ctx, `
	DELETE FROM chunks WHERE streamid=?1 AND msgid=?2;
	`)
	if err != nil {
		return err
	}

	d.deleteMessageStmt = stmt

	stmt, err = d.db.PrepareContext(ctx, `
	INSERT INTO message_info(msgid, seqnum, streamid, sender, receiver, length)
	VALUES(
		?1,
		(SELECT seqnum FROM chunks WHERE msgid=?1 ORDER BY seqnum ASC LIMIT 1),
		?2,
		?3,
		?4,
		(SELECT SUM(length(data)) FROM chunks WHERE msgid=?1)
	);
	`)
	if err != nil {
		return err
	}

	d.backfillMessageInfoStmt = stmt

	stmt, err = d.db.PrepareContext(ctx, `
	UPDATE chunks SET msgnum=idx-1 FROM (
		SELECT msgid AS ranked_msgid, ROW_NUMBER() OVER (ORDER BY seqnum) as idx
		FROM chunks
		WHERE streamid=?1 AND chunknum=0
	) WHERE msgid=ranked_msgid AND streamid=?1;
	`)
	if err != nil {
		return err
	}

	d.indexStreamMessagesStmt = stmt

	stmt, err = d.db.PrepareContext(ctx, `
	SELECT length FROM message_info WHERE msgid=?1 LIMIT 1;
	`)
	if err != nil {
		return err
	}

	d.getMessageLengthStmt = stmt

	stmt, err = d.db.PrepareContext(ctx, `
	UPDATE chunks
	SET endofstream = 1
	WHERE streamid = ?1 AND seqnum=(
		SELECT seqnum FROM chunks WHERE streamid=?1 ORDER BY seqnum DESC LIMIT 1
	);
	`)
	if err != nil {
		return err
	}

	d.endStreamStmt = stmt

	stmt, err = d.db.PrepareContext(ctx, `
	SELECT seqnum, streamid, msgid, data, endofstream, msghash, info
	FROM chunks
	WHERE
		seqnum>=?1   AND
		streamid>=?2 AND
		chunknum=?3  AND
		sender=?4    AND
		receiver=?5  AND
		hash=?6      AND
		endofmsg=?7  AND
		msgnum=0
	ORDER BY seqnum ASC;
	`)
	if err != nil {
		return err
	}

	d.identifyOutgoingMsgBySigStmt = stmt

	stmt, err = d.db.PrepareContext(ctx, `
	SELECT seqnum, streamid, msgid, chunknum, data, hash, endofmsg, endofstream, info
	FROM chunks
	WHERE
		seqnum >= ?1   AND
		streamid >= ?2 AND
		chunknum=0     AND
		sender=?3      AND
		receiver=?4    AND
		msgnum=0
	ORDER BY seqnum ASC
	LIMIT 1;
	`)
	if err != nil {
		return err
	}

	d.identifyIncomingMsgBySigStmt = stmt

	stmt, err = d.db.PrepareContext(ctx, `
	SELECT seqnum, streamid, msgid, chunknum, sender, receiver, data, hash, endofmsg, endofstream, info
	FROM chunks
	WHERE
		seqnum >= ?1   AND
		streamid >= ?2 AND
		chunknum=0     AND
		sender   IN (?3, ?4) AND
		receiver IN (?3, ?4) AND
		msgnum=0
	ORDER BY seqnum ASC
	LIMIT 1;
	`)
	if err != nil {
		return err
	}

	d.identifyStreamByRoles = stmt

	stmt, err = d.db.PrepareContext(ctx, `
	SELECT seqnum, streamid, msgid, chunknum, sender, receiver, data, hash, endofmsg, msgnum, endofstream, info
	FROM chunks
	ORDER BY seqnum ASC;
	`)
	if err != nil {
		return err
	}

	d.getAllChunksStmt = stmt

	stmt, err = d.db.PrepareContext(ctx, `
	SELECT streamid, msgid, chunknum, sender, receiver, data, hash, endofmsg, msgnum, endofstream, info
	FROM chunks
	WHERE seqnum = ?1
	LIMIT 1;
	`)
	if err != nil {
		return err
	}

	d.getChunkStmt = stmt

	stmt, err = d.db.PrepareContext(ctx, `SELECT COUNT(seqnum) FROM chunks;`)
	if err != nil {
		return err
	}

	d.getChunkCountStmt = stmt

	return nil
}

// Begin starts a new transaction on the database. All chunk read and write
// operations must be performed within a transaction.
//
// The caller must call either [ChunkDatabaseTx.Commit] or
// [ChunkDatabaseTx.Rollback] when done.
//
// Returns a database error if a transaction cannot be started.
func (d *ChunkDatabase) Begin() (tx *ChunkDatabaseTx, err error) {
	tx = &ChunkDatabaseTx{chunkdb: d}
	tx.tx, err = d.db.Begin()
	if err != nil {
		return nil, err
	}

	return tx, nil
}

func (d *ChunkDatabase) closeStatements() error {
	if d.addChunkStmt != nil {
		err := d.addChunkStmt.Close()
		if err != nil {
			return err
		}

		d.addChunkStmt = nil
	}

	if d.finalizeMessageStmt != nil {
		err := d.finalizeMessageStmt.Close()
		if err != nil {
			return err
		}

		d.finalizeMessageStmt = nil
	}

	if d.deleteMessageStmt != nil {
		err := d.deleteMessageStmt.Close()
		if err != nil {
			return err
		}

		d.deleteMessageStmt = nil
	}

	if d.backfillMessageInfoStmt != nil {
		err := d.backfillMessageInfoStmt.Close()
		if err != nil {
			return err
		}

		d.backfillMessageInfoStmt = nil
	}

	if d.indexStreamMessagesStmt != nil {
		err := d.indexStreamMessagesStmt.Close()
		if err != nil {
			return err
		}

		d.indexStreamMessagesStmt = nil
	}

	if d.getMessageLengthStmt != nil {
		err := d.getMessageLengthStmt.Close()
		if err != nil {
			return err
		}

		d.getMessageLengthStmt = nil
	}

	if d.endStreamStmt != nil {
		err := d.endStreamStmt.Close()
		if err != nil {
			return err
		}

		d.endStreamStmt = nil
	}

	if d.identifyOutgoingMsgBySigStmt != nil {
		err := d.identifyOutgoingMsgBySigStmt.Close()
		if err != nil {
			return err
		}

		d.identifyOutgoingMsgBySigStmt = nil
	}

	if d.identifyIncomingMsgBySigStmt != nil {
		err := d.identifyIncomingMsgBySigStmt.Close()
		if err != nil {
			return err
		}

		d.identifyIncomingMsgBySigStmt = nil
	}

	if d.identifyStreamByRoles != nil {
		err := d.identifyStreamByRoles.Close()
		if err != nil {
			return err
		}

		d.identifyStreamByRoles = nil
	}

	if d.getAllChunksStmt != nil {
		err := d.getAllChunksStmt.Close()
		if err != nil {
			return err
		}

		d.getAllChunksStmt = nil
	}

	if d.getChunkStmt != nil {
		err := d.getChunkStmt.Close()
		if err != nil {
			return err
		}

		d.getChunkStmt = nil
	}

	if d.getChunkCountStmt != nil {
		err := d.getChunkCountStmt.Close()
		if err != nil {
			return err
		}

		d.getChunkCountStmt = nil
	}

	return nil
}

// Commit closes all prepared statements and commits the transaction.
// After Commit returns, the transaction must not be used.
//
// Returns a database error if a statement cannot be closed or the
// commit fails.
func (tx *ChunkDatabaseTx) Commit() error {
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
// Returns a database error if a statement cannot be closed or the
// rollback fails.
func (tx *ChunkDatabaseTx) Rollback() error {
	if tx.tx != nil {
		if err := tx.tx.Rollback(); err != nil {
			return err
		}

		tx.tx = nil
	}

	return nil
}

// Close closes the database connection. After [ChunkDatabase.Close] returns,
// the database must not be used.
//
// Returns a database error if the underlying connection cannot be closed.
func (d *ChunkDatabase) Close() error {
	if d.db == nil {
		return nil
	}

	firstErr := d.closeStatements()

	if err := d.db.Close(); err != nil && firstErr == nil {
		firstErr = err
	}

	d.db = nil

	return firstErr
}

// Creates the database, its tables and indexes. Can be safely called multiple
// times. Once the table is created, it will enforce chunk size to match the
// value that was passed to [OpenChunkDatabase], even after the database is
// reopened. If there's a mismatch, database queries may fail.
//
// Returns a database error if the schema cannot be created.
func (d *ChunkDatabase) create(ctx context.Context) error {
	_, err := d.db.ExecContext(ctx, fmt.Sprintf(`
	CREATE TABLE IF NOT EXISTS chunks(
		seqnum      INTEGER PRIMARY KEY NOT NULL,
		streamid    INTEGER             NOT NULL,
		msgid       INTEGER             NOT NULL,
		chunknum    INTEGER             NOT NULL CHECK(chunknum >= 0),
		sender      TEXT                NOT NULL,
		receiver    TEXT                NOT NULL,
		data        BLOB                NOT NULL CHECK(length(data) == %d OR (length(data) <= %d AND endofmsg == 1)),
		hash        TEXT                NOT NULL CHECK(length(hash) == 32),
		msghash     TEXT                         CHECK(msghash IS NULL OR length(msghash) == 32),
		endofmsg    INTEGER             NOT NULL CHECK(endofmsg IN (0, 1)),
		msgnum      INTEGER             NOT NULL CHECK(msgnum >= 0),
		endofstream INTEGER             NOT NULL CHECK(endofstream IN (0, 1)),
		info        JSON
	);

	CREATE TABLE IF NOT EXISTS message_info(
		msgid    INTEGER PRIMARY KEY NOT NULL,
		seqnum   INTEGER             NOT NULL,
		streamid INTEGER             NOT NULL,
		sender   TEXT                NOT NULL,
		receiver TEXT                NOT NULL,
		length   INTEGER             NOT NULL
	);

	CREATE INDEX IF NOT EXISTS message_length_index ON message_info(
		sender,
		receiver,
		length   ASC,
		seqnum   ASC,
		streamid ASC
	);

	CREATE INDEX IF NOT EXISTS stream_index ON chunks(streamid ASC, seqnum ASC);
	CREATE INDEX IF NOT EXISTS message_index ON chunks(msgid ASC, seqnum ASC);
	CREATE INDEX IF NOT EXISTS send_signature_index ON chunks(
		msgnum ASC,
		endofmsg,
		hash,
		chunknum ASC,
		sender,
		receiver,
		seqnum ASC,
		streamid ASC
	);
	CREATE INDEX IF NOT EXISTS recv_signature_index ON chunks(
		msgnum ASC,
		chunknum ASC,
		sender,
		receiver,
		seqnum ASC,
		streamid ASC
	);

	CREATE TABLE IF NOT EXISTS metadata(key TEXT PRIMARY KEY, value BLOB);
	INSERT OR IGNORE INTO metadata(key, value) VALUES("chunkSize", %d);
	`, d.ChunkSize, d.ChunkSize, d.ChunkSize))
	return err
}

// Inserts a single chunk into the database. The chunk data must satisfy the
// schema constraints: data length must equal the configured chunk size (unless
// [Chunk.EndOfMessage] is true, in which case it may be smaller), and
// [Chunk.HashSoFar] must be exactly 32 characters.
//
// Returns a database error if the insert fails.
func (tx *ChunkDatabaseTx) AddChunk(ctx context.Context, chunk Chunk) error {
	_, err := tx.tx.StmtContext(ctx, tx.chunkdb.addChunkStmt).ExecContext(
		ctx,
		chunk.SequenceNumber,
		chunk.StreamID,
		chunk.MsgID,
		chunk.ChunkNumber,
		chunk.Sender,
		chunk.Receiver,
		chunk.Data,
		chunk.HashSoFar,
		chunk.EndOfMessage,
		chunk.MsgNumber,
		chunk.EndOfStream,
		chunk.Info,
	)

	if err != nil {
		return err
	}

	if chunk.EndOfMessage {
		return tx.finalizeMessage(ctx, chunk)
	}

	return nil
}

func (tx *ChunkDatabaseTx) finalizeMessage(ctx context.Context, lastMsgChunk Chunk) error {
	// here we just set msghash for all chunks within lastMsgChunk's message.

	if !lastMsgChunk.EndOfMessage {
		return errors.New("ChunkDatabaseTx.finalizeMessage(): lastMsgChunk must have EndOfMessage=true")
	}

	_, err := tx.tx.StmtContext(ctx, tx.chunkdb.finalizeMessageStmt).ExecContext(
		ctx,
		lastMsgChunk.HashSoFar,
		lastMsgChunk.MsgID,
	)
	if err != nil {
		return err
	}

	_, err = tx.tx.StmtContext(ctx, tx.chunkdb.backfillMessageInfoStmt).ExecContext(
		ctx,
		lastMsgChunk.MsgID,
		lastMsgChunk.StreamID,
		lastMsgChunk.Sender,
		lastMsgChunk.Receiver,
	)

	return err
}

// Delete a specific message associated with the given stream and having
// the provided message ID. Can be safely called multiple times.
//
// Returns a database error if the deletion fails.
func (tx *ChunkDatabaseTx) DeleteMessage(ctx context.Context, streamID int64, msgID int64) error {
	_, err := tx.tx.StmtContext(ctx, tx.chunkdb.deleteMessageStmt).ExecContext(
		ctx,
		streamID,
		msgID,
	)
	return err
}

// FinalizeStream numbers messages in the stream and marks last
// chunk of the given stream as the end of the stream. This method
// should be called after the stream is fully written.
//
// Returns a database error if the update fails.
func (tx *ChunkDatabaseTx) FinalizeStream(ctx context.Context, streamID int64) error {
	_, err := tx.tx.StmtContext(ctx, tx.chunkdb.endStreamStmt).ExecContext(ctx, streamID)
	if err != nil {
		return err
	}

	_, err = tx.tx.StmtContext(ctx, tx.chunkdb.indexStreamMessagesStmt).ExecContext(ctx, streamID)
	return err
}

// Queries the database for message length.
//
// If the message is not found, returns (0, [ErrMessageNotFound]), otherwise
// returns (message length in bytes, nil).
func (tx *ChunkDatabaseTx) GetMessageLength(ctx context.Context, msgID int64) (int64, error) {
	rows, err := tx.tx.StmtContext(ctx, tx.chunkdb.getMessageLengthStmt).QueryContext(ctx, msgID)
	if err != nil {
		return 0, err
	}
	defer func() { _ = rows.Close() }()

	if !rows.Next() {
		if err := rows.Err(); err != nil {
			return 0, err
		}

		return 0, ErrMessageNotFound
	}

	var length int64
	err = rows.Scan(&length)
	if err != nil {
		return 0, err
	}

	return length, nil
}

// Queries the database for a recorded chunk matching the given outgoing
// message signature. It searches stream-starting messages (msgnum = 0)
// by chunk number, sender/receiver roles, and rolling hash. It also filters by
// minimum sequence number and minimum stream ID. Results are sorted by
// sequence number in ascending order.
//
// When [OutgoingMessageSignature.EndOfMessage] is true, the first match is returned
// immediately. Otherwise, if more than one chunk matches,
// [ErrMessageIsAmbiguous] is returned.
//
// Returns the matched chunk on success or nil with no error if no match is
// found.
func (tx *ChunkDatabaseTx) MatchByOutgoingMsgSig(ctx context.Context, signature OutgoingMessageSignature) (*Chunk, error) {
	rows, err := tx.tx.StmtContext(ctx, tx.chunkdb.identifyOutgoingMsgBySigStmt).QueryContext(
		ctx,
		signature.MinSequenceNumber,
		signature.MinStreamID,
		signature.ChunkNumber,
		signature.Sender,
		signature.Receiver,
		signature.HashSoFar,
		signature.EndOfMessage,
	)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()

	var firstCandidate *Chunk
	var firstCandidateMsgHash string

	for rows.Next() {
		candidate := Chunk{
			Sender:       signature.Sender,
			Receiver:     signature.Receiver,
			ChunkNumber:  signature.ChunkNumber,
			HashSoFar:    signature.HashSoFar,
			EndOfMessage: signature.EndOfMessage,
			MsgNumber:    0,
		}

		var candidateMsgHash string

		err := rows.Scan(
			&candidate.SequenceNumber,
			&candidate.StreamID,
			&candidate.MsgID,
			&candidate.Data,
			&candidate.EndOfStream,
			&candidateMsgHash,
			&candidate.Info,
		)
		if err != nil {
			return nil, err
		}

		if firstCandidate == nil {
			firstCandidate = &candidate
			firstCandidateMsgHash = candidateMsgHash

			if signature.EndOfMessage {
				break
			}
		} else {
			if candidateMsgHash != firstCandidateMsgHash {
				return nil, ErrMessageIsAmbiguous
			}
		}
	}

	if err := rows.Err(); err != nil {
		return nil, err
	}

	return firstCandidate, nil
}

// Queries the database for the first incoming message matching the given
// signature. Unlike outgoing message matching, incoming messages are
// identified by role pair and sequence order rather than by content hash. Much
// like [ChunkDatabaseTx.MatchByOutgoingMsgSig], it also looks only for
// stream-starting messages.. It can also filter by minimum sequence
// number and minimum stream ID. Results are sorted by sequence number
// in ascending order.
//
// Returns the matched chunk on success. Returns nil with no error if no match
// is found. Database errors may also be returned.
func (tx *ChunkDatabaseTx) MatchByIncomingMsgSig(ctx context.Context, signature IncomingMessageSignature) (*Chunk, error) {
	rows, err := tx.tx.StmtContext(ctx, tx.chunkdb.identifyIncomingMsgBySigStmt).QueryContext(
		ctx,
		signature.MinSequenceNumber,
		signature.MinStreamID,
		signature.Sender,
		signature.Receiver,
	)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()

	if !rows.Next() {
		if err := rows.Err(); err != nil {
			return nil, err
		}

		return nil, nil
	}

	chunk := Chunk{
		Sender:    signature.Sender,
		Receiver:  signature.Receiver,
		MsgNumber: 0,
	}
	err = rows.Scan(
		&chunk.SequenceNumber,
		&chunk.StreamID,
		&chunk.MsgID,
		&chunk.ChunkNumber,
		&chunk.Data,
		&chunk.HashSoFar,
		&chunk.EndOfMessage,
		&chunk.EndOfStream,
		&chunk.Info,
	)
	if err != nil {
		return nil, err
	}

	return &chunk, nil
}

// Queries the database for the first matching stream starting message based
// on the specified roles. The matching message can be either outgoing or
// incoming. This method is useful for cases when the protocol agent doesn't
// have a way to tell what the initial direction of the stream is
// supposed to be. Like the other Match* methods, it can also filter by
// minimum sequence number and minimum stream ID. Results are sorted by
// sequence number in ascending order.
//
// Returns the matched chunk on success. Returns nil with no error if no match
// is found. Database errors may also be returned.
func (tx *ChunkDatabaseTx) MatchByRoles(ctx context.Context, signature AnyMessageSignature) (*Chunk, error) {
	rows, err := tx.tx.StmtContext(ctx, tx.chunkdb.identifyStreamByRoles).QueryContext(
		ctx,
		signature.MinSequenceNumber,
		signature.MinStreamID,
		signature.AgentRole,
		signature.ServerRole,
	)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()

	if !rows.Next() {
		if err := rows.Err(); err != nil {
			return nil, err
		}

		return nil, nil
	}

	chunk := Chunk{MsgNumber: 0}
	err = rows.Scan(
		&chunk.SequenceNumber,
		&chunk.StreamID,
		&chunk.MsgID,
		&chunk.ChunkNumber,
		&chunk.Sender,
		&chunk.Receiver,
		&chunk.Data,
		&chunk.HashSoFar,
		&chunk.EndOfMessage,
		&chunk.EndOfStream,
		&chunk.Info,
	)
	if err != nil {
		return nil, err
	}

	return &chunk, nil
}

// Reads all chunks from the database in sequence order and sends them to the
// channel as [ChunkOrError] values. The channel is closed when all chunks have
// been sent or an error occurs.
//
// Errors are communicated through the channel. If ctx is cancelled, the
// function stops sending and closes the channel.
func (tx *ChunkDatabaseTx) GetAllChunks(ctx context.Context) <-chan ChunkOrError {
	ch := make(chan ChunkOrError, 8)

	trySend := func(result ChunkOrError) bool {
		select {
		case <-ctx.Done():
			return false
		case ch <- result:
			return true
		}
	}

	go func() {
		defer close(ch)

		defer func() {
			if err := recover(); err != nil {
				trySend(ChunkOrError{Err: fmt.Errorf("panic: %v\n%s", err, debug.Stack())})
			}
		}()

		rows, err := tx.tx.StmtContext(ctx, tx.chunkdb.getAllChunksStmt).QueryContext(ctx)
		if err != nil {
			trySend(ChunkOrError{Err: err})
			return
		}
		defer func() { _ = rows.Close() }()

		for rows.Next() {
			chunk := Chunk{}

			err = rows.Scan(
				&chunk.SequenceNumber,
				&chunk.StreamID,
				&chunk.MsgID,
				&chunk.ChunkNumber,
				&chunk.Sender,
				&chunk.Receiver,
				&chunk.Data,
				&chunk.HashSoFar,
				&chunk.EndOfMessage,
				&chunk.MsgNumber,
				&chunk.EndOfStream,
				&chunk.Info,
			)
			if err != nil {
				trySend(ChunkOrError{Err: err})
				return
			}

			if !trySend(ChunkOrError{Chunk: &chunk}) {
				return
			}
		}

		if err := rows.Err(); err != nil {
			trySend(ChunkOrError{Err: err})
		}
	}()

	return ch
}

// GetChunk queries a single chunk by its sequence number. Returns the matching
// chunk on success, or nil with no error if no chunk has the given sequence
// number. Database errors may also be returned.
func (tx *ChunkDatabaseTx) GetChunk(ctx context.Context, sequenceNumber int64) (*Chunk, error) {
	rows, err := tx.tx.StmtContext(ctx, tx.chunkdb.getChunkStmt).QueryContext(ctx, sequenceNumber)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()

	if !rows.Next() {
		if err := rows.Err(); err != nil {
			return nil, err
		}

		return nil, nil
	}

	chunk := Chunk{SequenceNumber: sequenceNumber}
	err = rows.Scan(
		&chunk.StreamID,
		&chunk.MsgID,
		&chunk.ChunkNumber,
		&chunk.Sender,
		&chunk.Receiver,
		&chunk.Data,
		&chunk.HashSoFar,
		&chunk.EndOfMessage,
		&chunk.MsgNumber,
		&chunk.EndOfStream,
		&chunk.Info,
	)
	if err != nil {
		return nil, err
	}

	return &chunk, nil
}

// GetChunkCount returns the total number of chunks in the database.
// Returns a database error if the query fails.
func (tx *ChunkDatabaseTx) GetChunkCount(ctx context.Context) (int64, error) {
	rows, err := tx.tx.StmtContext(ctx, tx.chunkdb.getChunkCountStmt).QueryContext(ctx)
	if err != nil {
		return 0, err
	}
	defer func() { _ = rows.Close() }()

	if !rows.Next() {
		if err := rows.Err(); err != nil {
			return 0, err
		}

		return 0, nil
	}

	var count int64
	err = rows.Scan(&count)
	if err != nil {
		return 0, err
	}

	return count, nil
}
