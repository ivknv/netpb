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

// [ErrAmbiguousFlow] is returned when a query matches more than one recorded
// flow. This occurs when two conversations start with identical data and
// more information is needed to disambiguate.
var ErrAmbiguousFlow = errors.New("there are multiple matching flows")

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

	addChunkStmt                    *sql.Stmt
	finalizeFlowStmt                *sql.Stmt
	deleteFlowStmt                  *sql.Stmt
	markConversationStartStmt       *sql.Stmt
	endConversationStmt             *sql.Stmt
	identifySendFlowBySignatureStmt *sql.Stmt
	identifyRecvFlowBySignatureStmt *sql.Stmt
	identifyConversationByRoles     *sql.Stmt
	getAllChunksStmt                *sql.Stmt
	getChunkStmt                    *sql.Stmt
	getChunkCountStmt               *sql.Stmt
}

// [ChunkDatabaseTx] is a database transaction. All read and write operations
// on chunks happen within a transaction.
//
// [ChunkDatabaseTx] is not safe for concurrent use.
type ChunkDatabaseTx struct {
	chunkdb *ChunkDatabase

	tx *sql.Tx
}

// [Chunk] represents a single fixed-size data unit within a flow. Every chunk
// carries a rolling hash of all data up to and including this chunk in the
// flow, enabling flow matching during replay.
//
// If the chunk has Final set to true, it may be shorter than the configured
// chunk size.
type Chunk struct {
	SequenceNumber      int64  // Monotonically increasing global sequence number
	ConversationID      int64  // ID of the associated conversation
	FlowID              int64  // ID of the associated flow
	ChunkNumber         int64  // Zero-based index within the flow
	Sender              string // String that identifies the sender peer of this chunk/flow
	Receiver            string // String that identifies the receiver peer of this chunk/flow
	Data                []byte // Data that is carried by the chunk
	HashSoFar           string // hex-encoded 128-bit rolling hash of all data up to this chunk
	Final               bool   // True if this is the last chunk in the flow
	StartOfConversation bool   // True if this chunk belongs to the first flow of a conversation
	EndOfConversation   bool   // True if this is the last chunk of the conversation
	Label               string // Chunk's label
	Info                string // Additional information associated with the chunk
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
		c.ConversationID == other.ConversationID &&
		c.FlowID == other.FlowID &&
		c.ChunkNumber == other.ChunkNumber &&
		c.Sender == other.Sender &&
		c.Receiver == other.Receiver &&
		bytes.Equal(c.Data, other.Data) &&
		c.HashSoFar == other.HashSoFar &&
		c.Final == other.Final &&
		c.EndOfConversation == other.EndOfConversation &&
		c.StartOfConversation == other.StartOfConversation &&
		c.Label == other.Label &&
		c.Info == other.Info
}

// [SendFlowSignature] is a query used to match an incoming send-flow (client
// data) against recorded chunks during replay. The signature combines the
// chunk number, sender/receiver roles, and the rolling hash of the data
// accumulated so far.
type SendFlowSignature struct {
	MinSequenceNumber int64  // Minimum sequence number to match
	MinConversationID int64  // Minimum conversation ID to match
	ChunkNumber       int64  // Exact chunk number to match
	Sender            string // Exact sender string to match
	Receiver          string // Exact receiver string to match
	HashSoFar         string // Hex-encoded rolling hash up to the current chunk to match
	Final             bool   // True if matched chunk must be final in the flow
	Label             string // Label to match
}

// [RecvFlowSignature] is a query used to match an incoming receive-flow
// against recorded chunks. Unlike [SendFlowSignature], it matches by
// roles only — no hash is needed because receive-flows are identified
// by order, not content.
type RecvFlowSignature struct {
	MinSequenceNumber int64  // Minimum sequence number to match
	MinConversationID int64  // Minimum conversation ID to match
	Sender            string // Exact sender string to match
	Receiver          string // Exact receiver string to match
	Label             string // Label to match
}

// [AnyFlowSignature] is a query used to match the next conversation
// (or rather its first flow) based on roles. Unlike [RecvFlowSignature], this
// one can match either send or receive flows. This is useful in cases when the
// protocol agent has no way of knowing of what the initial direction of the
// conversation is supposed to be.
type AnyFlowSignature struct {
	MinSequenceNumber int64  // Minimum sequence number to match
	MinConversationID int64  // Minimum conversation ID to match
	AgentRole         string // Agent's role
	ServerRole        string // Server's role
	Label             string // Label to match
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
		seqnum, convid, flowid, chunknum, sender, receiver, data, hash, final,
		startofconv, endofconv, label, info
	)
	VALUES(?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13);
	`)
	if err != nil {
		return err
	}

	d.addChunkStmt = stmt

	stmt, err = d.db.PrepareContext(ctx, `
	UPDATE chunks SET flowhash=?1 WHERE flowid=?2;
	`)
	if err != nil {
		return err
	}

	d.finalizeFlowStmt = stmt

	stmt, err = d.db.PrepareContext(ctx, `
	DELETE FROM chunks WHERE convid=?1 AND flowid=?2;
	`)
	if err != nil {
		return err
	}

	d.deleteFlowStmt = stmt

	stmt, err = d.db.PrepareContext(ctx, `
	UPDATE chunks
	SET startofconv = 1
	WHERE convid = ?1 AND flowid=(
		SELECT flowid FROM chunks WHERE convid=?1 ORDER BY flowid ASC LIMIT 1
	);
	`)
	if err != nil {
		return err
	}

	d.markConversationStartStmt = stmt

	stmt, err = d.db.PrepareContext(ctx, `
	UPDATE chunks
	SET endofconv = 1
	WHERE convid = ?1 AND seqnum=(
		SELECT seqnum FROM chunks WHERE convid=?1 ORDER BY seqnum DESC LIMIT 1
	);
	`)
	if err != nil {
		return err
	}

	d.endConversationStmt = stmt

	stmt, err = d.db.PrepareContext(ctx, `
	SELECT seqnum, convid, flowid, data, endofconv, flowhash, info
	FROM chunks
	WHERE
		seqnum>=?1    AND
		convid>=?2    AND
		chunknum=?3   AND
		sender=?4     AND
		receiver=?5   AND
		hash=?6       AND
		final=?7      AND
		label=?8      AND
		startofconv=1
	ORDER BY seqnum ASC;
	`)
	if err != nil {
		return err
	}

	d.identifySendFlowBySignatureStmt = stmt

	stmt, err = d.db.PrepareContext(ctx, `
	SELECT seqnum, convid, flowid, chunknum, data, hash, final, endofconv, info
	FROM chunks
	WHERE
		seqnum >= ?1  AND
		convid >= ?2  AND
		chunknum=0    AND
		sender=?3     AND
		receiver=?4   AND
		label=?5      AND
		startofconv=1
	ORDER BY seqnum ASC
	LIMIT 1;
	`)
	if err != nil {
		return err
	}

	d.identifyRecvFlowBySignatureStmt = stmt

	stmt, err = d.db.PrepareContext(ctx, `
	SELECT seqnum, convid, flowid, chunknum, sender, receiver, data, hash, final, endofconv, info
	FROM chunks
	WHERE
		seqnum >= ?1 AND
		convid >= ?2 AND
		chunknum=0   AND
		sender   IN (?3, ?4) AND
		receiver IN (?3, ?4) AND
		label=?5             AND
		startofconv=1
	ORDER BY seqnum ASC
	LIMIT 1;
	`)
	if err != nil {
		return err
	}

	d.identifyConversationByRoles = stmt

	stmt, err = d.db.PrepareContext(ctx, `
	SELECT seqnum, convid, flowid, chunknum, sender, receiver, data, hash, final, startofconv, endofconv, label, info
	FROM chunks
	ORDER BY seqnum ASC;
	`)
	if err != nil {
		return err
	}

	d.getAllChunksStmt = stmt

	stmt, err = d.db.PrepareContext(ctx, `
	SELECT convid, flowid, chunknum, sender, receiver, data, hash, final, startofconv, endofconv, label, info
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

	if d.finalizeFlowStmt != nil {
		err := d.finalizeFlowStmt.Close()
		if err != nil {
			return err
		}

		d.finalizeFlowStmt = nil
	}

	if d.deleteFlowStmt != nil {
		err := d.deleteFlowStmt.Close()
		if err != nil {
			return err
		}

		d.deleteFlowStmt = nil
	}

	if d.markConversationStartStmt != nil {
		err := d.markConversationStartStmt.Close()
		if err != nil {
			return err
		}

		d.markConversationStartStmt = nil
	}

	if d.endConversationStmt != nil {
		err := d.endConversationStmt.Close()
		if err != nil {
			return err
		}

		d.endConversationStmt = nil
	}

	if d.identifySendFlowBySignatureStmt != nil {
		err := d.identifySendFlowBySignatureStmt.Close()
		if err != nil {
			return err
		}

		d.identifySendFlowBySignatureStmt = nil
	}

	if d.identifyRecvFlowBySignatureStmt != nil {
		err := d.identifyRecvFlowBySignatureStmt.Close()
		if err != nil {
			return err
		}

		d.identifyRecvFlowBySignatureStmt = nil
	}

	if d.identifyConversationByRoles != nil {
		err := d.identifyConversationByRoles.Close()
		if err != nil {
			return err
		}

		d.identifyConversationByRoles = nil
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
		convid      INTEGER             NOT NULL,
		flowid      INTEGER             NOT NULL,
		chunknum    INTEGER             NOT NULL  CHECK(chunknum >= 0),
		sender      TEXT                NOT NULL,
		receiver    TEXT                NOT NULL,
		label       TEXT                NOT NULL DEFAULT(''),
		data        BLOB                NOT NULL  CHECK(length(data) == %d OR (length(data) <= %d AND final == 1)),
		hash        TEXT                NOT NULL  CHECK(length(hash) == 32),
		flowhash    TEXT                          CHECK(flowhash IS NULL OR length(flowhash) == 32),
		final       INTEGER             NOT NULL  CHECK(final IN (0, 1)),
		startofconv INTEGER             NOT NULL  CHECK(startofconv IN (0, 1)),
		endofconv   INTEGER             NOT NULL  CHECK(endofconv IN (0, 1)),
		info        JSON
	);
	CREATE INDEX IF NOT EXISTS conversation_index ON chunks(convid ASC, seqnum ASC);
	CREATE INDEX IF NOT EXISTS send_signature_index ON chunks(
		startofconv,
		final,
		hash,
		chunknum ASC,
		label,
		sender,
		receiver,
		seqnum ASC,
		convid ASC
	);
	CREATE INDEX IF NOT EXISTS recv_signature_index ON chunks(
		startofconv,
		chunknum ASC,
		label,
		sender,
		receiver,
		seqnum ASC,
		convid ASC
	);

	CREATE TABLE IF NOT EXISTS metadata(key TEXT PRIMARY KEY, value BLOB);
	INSERT OR IGNORE INTO metadata(key, value) VALUES("chunkSize", %d);
	`, d.ChunkSize, d.ChunkSize, d.ChunkSize))
	return err
}

// Inserts a single chunk into the database. The chunk data must satisfy the
// schema constraints: data length must equal the configured chunk size (unless
// [Chunk.Final] is true, in which case it may be smaller), and
// [Chunk.HashSoFar] must be exactly 32 characters.
//
// Returns a database error if the insert fails.
func (tx *ChunkDatabaseTx) AddChunk(ctx context.Context, chunk Chunk) error {
	_, err := tx.tx.StmtContext(ctx, tx.chunkdb.addChunkStmt).ExecContext(
		ctx,
		chunk.SequenceNumber,
		chunk.ConversationID,
		chunk.FlowID,
		chunk.ChunkNumber,
		chunk.Sender,
		chunk.Receiver,
		chunk.Data,
		chunk.HashSoFar,
		chunk.Final,
		chunk.StartOfConversation,
		chunk.EndOfConversation,
		chunk.Label,
		chunk.Info,
	)

	if err != nil {
		return err
	}

	if chunk.Final {
		return tx.finalizeFlow(ctx, chunk)
	}

	return nil
}

func (tx *ChunkDatabaseTx) finalizeFlow(ctx context.Context, lastFlowChunk Chunk) error {
	// here we just set flowhash for all chunks within lastFlowChunk's flow.

	if !lastFlowChunk.Final {
		return errors.New("ChunkDatabaseTx.finalizeFlow(): lastFlowChunk must have Final=true")
	}

	_, err := tx.tx.StmtContext(ctx, tx.chunkdb.finalizeFlowStmt).ExecContext(
		ctx,
		lastFlowChunk.HashSoFar,
		lastFlowChunk.FlowID,
	)
	return err
}

// Delete a specific flow associated with the given conversation and having the
// provided flow ID. Can be safely called multiple times.
//
// Returns a database error if the deletion fails.
func (tx *ChunkDatabaseTx) DeleteFlow(ctx context.Context, conversationID int64, flowID int64) error {
	_, err := tx.tx.StmtContext(ctx, tx.chunkdb.deleteFlowStmt).ExecContext(
		ctx,
		conversationID,
		flowID,
	)
	return err
}

// MarkConversationStart marks the first flow of the given conversation as the
// start of that conversation. It is safe to call multiple times for the
// same conversation ID.
//
// Returns a database error if the update fails.
func (tx *ChunkDatabaseTx) MarkConversationStart(ctx context.Context, conversationID int64) error {
	_, err := tx.tx.StmtContext(ctx, tx.chunkdb.markConversationStartStmt).ExecContext(ctx, conversationID)
	return err
}

// EndConversation marks the last chunk of the given conversation as the
// end of that conversation. It is safe to call multiple times for the
// same conversation ID.
//
// Returns a database error if the update fails.
func (tx *ChunkDatabaseTx) EndConversation(ctx context.Context, conversationID int64) error {
	_, err := tx.tx.StmtContext(ctx, tx.chunkdb.endConversationStmt).ExecContext(ctx, conversationID)
	return err
}

// Queries the database for a recorded chunk matching the given send-flow
// signature. It searches conversation-starting flows (startofconv = 1) by
// chunk number, sender/receiver roles, and rolling hash. It also filters
// by minimum sequence number and minimum conversation ID. Results are sorted
// by sequence number in ascending order.
//
// When [SendFlowSignature.Final] is true, the first match is returned immediately.
// Otherwise, if more than one chunk matches, [ErrAmbiguousFlow] is returned.
//
// Returns the matched chunk on success or nil with no error if no match is
// found.
func (tx *ChunkDatabaseTx) MatchConversationBySendSig(ctx context.Context, signature SendFlowSignature) (*Chunk, error) {
	rows, err := tx.tx.StmtContext(ctx, tx.chunkdb.identifySendFlowBySignatureStmt).QueryContext(
		ctx,
		signature.MinSequenceNumber,
		signature.MinConversationID,
		signature.ChunkNumber,
		signature.Sender,
		signature.Receiver,
		signature.HashSoFar,
		signature.Final,
		signature.Label,
	)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()

	var firstCandidate *Chunk
	var firstCandidateFlowHash string

	for rows.Next() {
		candidate := Chunk{
			Sender:              signature.Sender,
			Receiver:            signature.Receiver,
			ChunkNumber:         signature.ChunkNumber,
			HashSoFar:           signature.HashSoFar,
			Final:               signature.Final,
			StartOfConversation: true,
			Label:               signature.Label,
		}

		var candidateFlowHash string

		err := rows.Scan(
			&candidate.SequenceNumber,
			&candidate.ConversationID,
			&candidate.FlowID,
			&candidate.Data,
			&candidate.EndOfConversation,
			&candidateFlowHash,
			&candidate.Info,
		)
		if err != nil {
			return nil, err
		}

		if firstCandidate == nil {
			firstCandidate = &candidate
			firstCandidateFlowHash = candidateFlowHash

			if signature.Final {
				break
			}
		} else {
			if candidateFlowHash != firstCandidateFlowHash {
				return nil, ErrAmbiguousFlow
			}
		}
	}

	if err := rows.Err(); err != nil {
		return nil, err
	}

	return firstCandidate, nil
}

// Queries the database for the first receive-flow matching the given
// signature. Unlike send-flow matching, receive-flows are identified by role
// pair and sequence order rather than by content hash. Much like
// [ChunkDatabaseTx.MatchConversationBySendSig], it also looks only for
// conversation-starting flows. It can also filter by minimum sequence number
// and minimum conversation ID. Results are sorted by sequence number in
// ascending order.
//
// Returns the matched chunk on success. Returns nil with no error if no
// match is found. Database errors may also be returned.
func (tx *ChunkDatabaseTx) MatchConversationByRecvSig(ctx context.Context, signature RecvFlowSignature) (*Chunk, error) {
	rows, err := tx.tx.StmtContext(ctx, tx.chunkdb.identifyRecvFlowBySignatureStmt).QueryContext(
		ctx,
		signature.MinSequenceNumber,
		signature.MinConversationID,
		signature.Sender,
		signature.Receiver,
		signature.Label,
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
		Sender:              signature.Sender,
		Receiver:            signature.Receiver,
		StartOfConversation: true,
		Label:               signature.Label,
	}
	err = rows.Scan(
		&chunk.SequenceNumber,
		&chunk.ConversationID,
		&chunk.FlowID,
		&chunk.ChunkNumber,
		&chunk.Data,
		&chunk.HashSoFar,
		&chunk.Final,
		&chunk.EndOfConversation,
		&chunk.Info,
	)
	if err != nil {
		return nil, err
	}

	return &chunk, nil
}

// Queries the database for the first matching conversation starting flow based
// on the specified roles. The direction of the matching flow can be either
// send or receive. This method is useful for cases when the protocol agent
// doesn't have a way to tell what the initial direction of the conversation is
// supposed to be. Like the other Match* methods, it can also filter by minimum
// sequence number and minimum conversation ID. Results are sorted by sequence
// number in ascending order.
//
// Returns the matched chunk on success. Returns nil with no error if no match
// is found. Database errors may also be returned.
func (tx *ChunkDatabaseTx) MatchFlowByRoles(ctx context.Context, signature AnyFlowSignature) (*Chunk, error) {
	rows, err := tx.tx.StmtContext(ctx, tx.chunkdb.identifyConversationByRoles).QueryContext(
		ctx,
		signature.MinSequenceNumber,
		signature.MinConversationID,
		signature.AgentRole,
		signature.ServerRole,
		signature.Label,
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

	chunk := Chunk{StartOfConversation: true, Label: signature.Label}
	err = rows.Scan(
		&chunk.SequenceNumber,
		&chunk.ConversationID,
		&chunk.FlowID,
		&chunk.ChunkNumber,
		&chunk.Sender,
		&chunk.Receiver,
		&chunk.Data,
		&chunk.HashSoFar,
		&chunk.Final,
		&chunk.EndOfConversation,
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
				&chunk.ConversationID,
				&chunk.FlowID,
				&chunk.ChunkNumber,
				&chunk.Sender,
				&chunk.Receiver,
				&chunk.Data,
				&chunk.HashSoFar,
				&chunk.Final,
				&chunk.StartOfConversation,
				&chunk.EndOfConversation,
				&chunk.Label,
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
		&chunk.ConversationID,
		&chunk.FlowID,
		&chunk.ChunkNumber,
		&chunk.Sender,
		&chunk.Receiver,
		&chunk.Data,
		&chunk.HashSoFar,
		&chunk.Final,
		&chunk.StartOfConversation,
		&chunk.EndOfConversation,
		&chunk.Label,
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
