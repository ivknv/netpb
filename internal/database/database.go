package database

import (
	"bytes"
	"context"
	"database/sql"
	"errors"
	"fmt"

	_ "modernc.org/sqlite"
)

const (
	DefaultChunkSize int = 32 * 1024
)

type ChunkDatabase struct {
	ChunkSize int

	db *sql.DB
}

type ChunkDatabaseTx struct {
	msgdb *ChunkDatabase

	tx *sql.Tx

	addChunkStmt                    *sql.Stmt
	endConversationStmt             *sql.Stmt
	identifySendFlowBySignatureStmt *sql.Stmt
	identifyRecvFlowBySignatureStmt *sql.Stmt
	getAllChunksStmt                *sql.Stmt
	getChunkStmt                    *sql.Stmt
	getChunkCountStmt               *sql.Stmt
}

type Chunk struct {
	SequenceNumber      int64
	ConversationID      int64
	FlowID              int64
	ChunkNumber         int64
	Sender              string
	Receiver            string
	Data                []byte
	HashSoFar           []byte
	Final               bool
	StartOfConversation bool
	EndOfConversation   bool
}

type ChunkOrError struct {
	Chunk *Chunk
	Err   error
}

func (c Chunk) Equal(other Chunk) bool {
	return c.SequenceNumber == other.SequenceNumber &&
		c.ConversationID == other.ConversationID &&
		c.FlowID == other.FlowID &&
		c.ChunkNumber == other.ChunkNumber &&
		c.Sender == other.Sender &&
		c.Receiver == other.Receiver &&
		bytes.Equal(c.Data, other.Data) &&
		bytes.Equal(c.HashSoFar, other.HashSoFar) &&
		c.Final == other.Final &&
		c.EndOfConversation == other.EndOfConversation &&
		c.StartOfConversation == other.StartOfConversation
}

type FlowHeaders struct {
	ConversationID      int64
	FlowID              int64
	Sender              string
	Receiver            string
	StartOfConversation bool
}

type SendFlowSignature struct {
	MinSequenceNumber int64
	MinConversationID int64
	ChunkNumber       int64
	Sender            string
	Receiver          string
	HashSoFar         []byte
	Final             bool
}

type RecvFlowSignature struct {
	MinSequenceNumber int64
	MinConversationID int64
	Sender            string
	Receiver          string
}

type ChunkExpectation struct {
	FlowID   int64
	Sender   string
	Receiver string
}

func checkIfMetadataExists(ctx context.Context, db *sql.DB) (bool, error) {
	rows, err := db.QueryContext(ctx, `SELECT 1 FROM sqlite_schema WHERE type='table' AND name='metadata' LIMIT 1;`)
	if err != nil {
		return false, err
	}
	defer rows.Close()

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
	defer rows.Close()

	if rows.Next() {
		var chunkSize int
		if err := rows.Scan(&chunkSize); err != nil {
			db.Close()
			return 0, err
		}

		return chunkSize, nil
	}

	return 0, rows.Err()
}

// Open a [ChunkDatabase]
// path specifies the database path,
// defaultChunkSize specifies the default chunk size
func OpenChunkDatabase(ctx context.Context, path string, defaultChunkSize int) (*ChunkDatabase, error) {
	d := ChunkDatabase{ChunkSize: defaultChunkSize}

	db, err := sql.Open("sqlite", path)
	if err != nil {
		return nil, err
	}

	_, err = db.Exec("PRAGMA journal_mode=WAL; PRAGMA synchronous=normal;")
	if err != nil {
		db.Close()
		return nil, err
	}

	metadataExists, err := checkIfMetadataExists(ctx, db)
	if err != nil {
		db.Close()
		return nil, err
	}

	if metadataExists {
		chunkSize, err := getChunkSizeFromMetadata(ctx, db)
		if err != nil {
			db.Close()
			return nil, err
		}

		d.ChunkSize = chunkSize
	}

	d.db = db

	return &d, nil
}

func (d *ChunkDatabase) Begin() (tx *ChunkDatabaseTx, err error) {
	tx = &ChunkDatabaseTx{msgdb: d}
	tx.tx, err = d.db.Begin()
	if err != nil {
		return nil, err
	}

	return tx, nil
}

func (tx *ChunkDatabaseTx) closeStatements() error {
	if tx.addChunkStmt != nil {
		err := tx.addChunkStmt.Close()
		if err != nil {
			return err
		}

		tx.addChunkStmt = nil
	}

	if tx.endConversationStmt != nil {
		err := tx.endConversationStmt.Close()
		if err != nil {
			return err
		}

		tx.endConversationStmt = nil
	}

	if tx.identifySendFlowBySignatureStmt != nil {
		err := tx.identifySendFlowBySignatureStmt.Close()
		if err != nil {
			return err
		}

		tx.identifySendFlowBySignatureStmt = nil
	}

	if tx.identifyRecvFlowBySignatureStmt != nil {
		err := tx.identifyRecvFlowBySignatureStmt.Close()
		if err != nil {
			return err
		}

		tx.identifyRecvFlowBySignatureStmt = nil
	}

	if tx.getAllChunksStmt != nil {
		err := tx.getAllChunksStmt.Close()
		if err != nil {
			return err
		}

		tx.getAllChunksStmt = nil
	}

	if tx.getChunkStmt != nil {
		err := tx.getChunkStmt.Close()
		if err != nil {
			return err
		}

		tx.getChunkStmt = nil
	}

	if tx.getChunkCountStmt != nil {
		err := tx.getChunkCountStmt.Close()
		if err != nil {
			return err
		}

		tx.getChunkCountStmt = nil
	}

	return nil
}

func (tx *ChunkDatabaseTx) Commit() error {
	if tx.tx != nil {
		if err := tx.closeStatements(); err != nil {
			return err
		}

		if err := tx.tx.Commit(); err != nil {
			return err
		}

		tx.tx = nil
	}

	return nil
}

func (tx *ChunkDatabaseTx) Rollback() error {
	if tx.tx != nil {
		if err := tx.closeStatements(); err != nil {
			return err
		}

		if err := tx.tx.Rollback(); err != nil {
			return err
		}

		tx.tx = nil
	}

	return nil
}

func (d *ChunkDatabase) Close() error {
	if d.db == nil {
		return nil
	}

	err := d.db.Close()
	if err != nil {
		return err
	}

	d.db = nil

	return nil
}

func (tx *ChunkDatabaseTx) Create(ctx context.Context) error {
	_, err := tx.tx.ExecContext(ctx, fmt.Sprintf(`
	CREATE TABLE IF NOT EXISTS chunks(
		seqnum      INTEGER PRIMARY KEY NOT NULL,
		convid      INTEGER             NOT NULL,
		flowid      INTEGER             NOT NULL,
		chunknum    INTEGER             NOT NULL  CHECK(chunknum >= 0),
		sender      TEXT                NOT NULL,
		receiver    TEXT                NOT NULL,
		data        BLOB                NOT NULL  CHECK(length(data) == %d OR (length(data) <= %d AND final == 1)),
		hash        BLOB                NOT NULL  CHECK(length(hash) == 16),
		final       INTEGER             NOT NULL  CHECK(final IN (0, 1)),
		startofconv INTEGER             NOT NULL  CHECK(startofconv IN (0, 1)),
		endofconv   INTEGER             NOT NULL  CHECK(endofconv IN (0, 1))
	);
	CREATE INDEX IF NOT EXISTS conversation_index ON chunks(convid ASC, seqnum ASC);
	CREATE INDEX IF NOT EXISTS send_signature_index ON chunks(
		chunknum ASC,
		sender,
		receiver,
		hash,
		final,
		startofconv,
		seqnum ASC,
		convid ASC
	);
	CREATE INDEX IF NOT EXISTS recv_signature_index ON chunks(
		chunknum ASC,
		sender,
		receiver,
		startofconv,
		seqnum ASC,
		convid ASC
	);

	CREATE TABLE IF NOT EXISTS metadata(key TEXT PRIMARY KEY, value BLOB);
	INSERT OR IGNORE INTO metadata(key, value) VALUES("chunkSize", %d);
	`, tx.msgdb.ChunkSize, tx.msgdb.ChunkSize, tx.msgdb.ChunkSize))
	return err
}

func (tx *ChunkDatabaseTx) AddChunk(ctx context.Context, chunk Chunk) error {
	if tx.addChunkStmt == nil {
		stmt, err := tx.tx.PrepareContext(ctx, `
		INSERT INTO chunks(seqnum, convid, flowid, chunknum, sender, receiver, data, hash, final, startofconv, endofconv)
		VALUES(?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11);
		`)
		if err != nil {
			return err
		}

		tx.addChunkStmt = stmt
	}

	_, err := tx.addChunkStmt.ExecContext(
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
	)
	return err
}

func (tx *ChunkDatabaseTx) EndConversation(ctx context.Context, conversationID int64) error {
	if tx.endConversationStmt == nil {
		stmt, err := tx.tx.PrepareContext(ctx, `
		UPDATE chunks
		SET endofconv = 1
		WHERE convid = ?1 AND seqnum=(
			SELECT seqnum FROM chunks WHERE convid=?1 ORDER BY seqnum DESC LIMIT 1
		);
		`)
		if err != nil {
			return err
		}

		tx.endConversationStmt = stmt
	}

	_, err := tx.endConversationStmt.ExecContext(ctx, conversationID)
	return err
}

var (
	ErrAmbiguousFlow = errors.New("There are multiple matching flows")
)

func (tx *ChunkDatabaseTx) MatchConversationBySendSig(ctx context.Context, signature SendFlowSignature) (*Chunk, error) {
	if tx.identifySendFlowBySignatureStmt == nil {
		stmt, err := tx.tx.PrepareContext(ctx, `
		SELECT seqnum, convid, flowid, data, endofconv
		FROM chunks
		WHERE
			seqnum>=?1    AND
			convid>=?2    AND
			chunknum=?3   AND
			sender=?4     AND
			receiver=?5   AND
			hash=?6       AND
			final=?7      AND
			startofconv=1
		ORDER BY seqnum ASC;
		`)
		if err != nil {
			return nil, err
		}

		tx.identifySendFlowBySignatureStmt = stmt
	}

	rows, err := tx.identifySendFlowBySignatureStmt.QueryContext(
		ctx,
		signature.MinSequenceNumber,
		signature.MinConversationID,
		signature.ChunkNumber,
		signature.Sender,
		signature.Receiver,
		signature.HashSoFar,
		signature.Final,
	)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var firstCandidate *Chunk

	for rows.Next() {
		candidate := Chunk{
			Sender:              signature.Sender,
			Receiver:            signature.Receiver,
			ChunkNumber:         signature.ChunkNumber,
			HashSoFar:           signature.HashSoFar,
			Final:               signature.Final,
			StartOfConversation: true,
		}

		err := rows.Scan(
			&candidate.SequenceNumber,
			&candidate.ConversationID,
			&candidate.FlowID,
			&candidate.Data,
			&candidate.EndOfConversation,
		)
		if err != nil {
			return nil, err
		}

		if firstCandidate == nil {
			firstCandidate = &candidate

			if signature.Final {
				break
			}
		} else {
			return nil, ErrAmbiguousFlow
		}
	}

	if err := rows.Err(); err != nil {
		return nil, err
	}

	return firstCandidate, nil
}

func (tx *ChunkDatabaseTx) MatchConversationByRecvSig(ctx context.Context, signature RecvFlowSignature) (*Chunk, error) {
	if tx.identifyRecvFlowBySignatureStmt == nil {
		stmt, err := tx.tx.PrepareContext(ctx, `
		SELECT seqnum, convid, flowid, chunknum, data, hash, final, endofconv
		FROM chunks
		WHERE
			seqnum >= ?1  AND
			convid >= ?2  AND
			chunknum=0    AND
			sender=?3     AND
			receiver=?4   AND
			startofconv=1
		ORDER BY seqnum ASC
		LIMIT 1;
		`)
		if err != nil {
			return nil, err
		}

		tx.identifyRecvFlowBySignatureStmt = stmt
	}

	rows, err := tx.identifyRecvFlowBySignatureStmt.QueryContext(
		ctx,
		signature.MinSequenceNumber,
		signature.MinConversationID,
		signature.Sender,
		signature.Receiver,
	)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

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
	)
	if err != nil {
		return nil, err
	}

	return &chunk, nil
}

func (tx *ChunkDatabaseTx) GetAllChunks(ctx context.Context, ch chan ChunkOrError) {
	defer close(ch)

	trySend := func (result ChunkOrError) bool {
		select {
		case <-ctx.Done():
			return false
		case ch <- result:
			return true
		}
	}

	if tx.getAllChunksStmt == nil {
		stmt, err := tx.tx.PrepareContext(ctx, `
		SELECT seqnum, convid, flowid, chunknum, sender, receiver, data, hash, final, startofconv, endofconv
		FROM chunks
		ORDER BY seqnum ASC;
		`)
		if err != nil {
			trySend(ChunkOrError{Err: err})
			return
		}

		tx.getAllChunksStmt = stmt
	}

	rows, err := tx.getAllChunksStmt.QueryContext(ctx)
	if err != nil {
		trySend(ChunkOrError{Err: err})
		return
	}
	defer rows.Close()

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
}

func (tx *ChunkDatabaseTx) GetChunk(ctx context.Context, sequenceNumber int64) (*Chunk, error) {
	if tx.getChunkStmt == nil {
		stmt, err := tx.tx.PrepareContext(ctx, `
		SELECT convid, flowid, chunknum, sender, receiver, data, hash, final, startofconv, endofconv
		FROM chunks
		WHERE seqnum = ?1
		LIMIT 1;
		`)
		if err != nil {
			return nil, err
		}

		tx.getChunkStmt = stmt
	}

	rows, err := tx.getChunkStmt.QueryContext(ctx, sequenceNumber)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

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
	)
	if err != nil {
		return nil, err
	}

	return &chunk, nil
}

func (tx *ChunkDatabaseTx) GetChunkCount(ctx context.Context) (int64, error) {
	if tx.getChunkCountStmt == nil {
		stmt, err := tx.tx.PrepareContext(ctx, `SELECT COUNT(seqnum) FROM chunks;`)
		if err != nil {
			return 0, err
		}

		tx.getChunkCountStmt = stmt
	}

	rows, err := tx.getChunkCountStmt.QueryContext(ctx)
	if err != nil {
		return 0, err
	}
	defer rows.Close()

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
