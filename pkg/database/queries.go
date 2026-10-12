package database

import (
	"context"
	"database/sql"
	"iter"

	"github.com/ivknv/netpb/pkg/types"
)

type addChunkQuery struct{ queryBase }

func (q *addChunkQuery) Prepare(ctx context.Context, db *sql.DB) error {
	return q.queryBase.Prepare(ctx, db, `
	INSERT INTO chunks(
		seqnum, convid, slot, chunknum, sender, receiver, data,
		hash, prevhash, endofmsg, msgnum, endofstream, endofconv
	)
	VALUES(?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13);
	`)
}

func (q *addChunkQuery) Exec(ctx context.Context, tx *sql.Tx, chunk types.Chunk) error {
	_, err := q.Stmt(ctx, tx).ExecContext(
		ctx,
		chunk.SequenceNumber,
		chunk.ConversationID,
		chunk.Slot,
		chunk.ChunkNumber,
		chunk.Sender,
		chunk.Receiver,
		[]byte(chunk.Data),
		chunk.HashSoFar,
		chunk.PreviousHash,
		chunk.EndOfMessage,
		chunk.MsgNumber,
		chunk.EndOfStream,
		chunk.EndOfConversation,
	)
	return err
}

type getAllChunksQuery struct{ queryBase }

func (q *getAllChunksQuery) Prepare(ctx context.Context, db *sql.DB) error {
	return q.queryBase.Prepare(ctx, db, `
	SELECT
		seqnum, convid, slot, chunknum, sender, receiver, data,
		hash, prevhash, endofmsg, msgnum, endofstream, endofconv
	FROM chunks
	ORDER BY seqnum ASC;
	`)
}

func (q *getAllChunksQuery) Many(ctx context.Context, tx *sql.Tx) iter.Seq2[*types.Chunk, error] {
	return func(yield func(*types.Chunk, error) bool) {
		rows, err := q.Stmt(ctx, tx).QueryContext(ctx)
		if err != nil {
			_ = yield(nil, err)
			return
		}
		defer func() { _ = rows.Close() }()

		for rows.Next() {
			chunk := types.Chunk{}

			err = rows.Scan(
				&chunk.SequenceNumber,
				&chunk.ConversationID,
				&chunk.Slot,
				&chunk.ChunkNumber,
				&chunk.Sender,
				&chunk.Receiver,
				&chunk.Data,
				&chunk.HashSoFar,
				&chunk.PreviousHash,
				&chunk.EndOfMessage,
				&chunk.MsgNumber,
				&chunk.EndOfStream,
				&chunk.EndOfConversation,
			)
			if err != nil {
				_ = yield(nil, err)
				return
			}

			if !yield(&chunk, nil) {
				return
			}
		}

		if err := rows.Err(); err != nil {
			_ = yield(nil, err)
		}
	}
}

type getConversationChunksQuery struct{ queryBase }

func (q *getConversationChunksQuery) Prepare(ctx context.Context, db *sql.DB) error {
	return q.queryBase.Prepare(ctx, db, `
	SELECT
		seqnum, slot, chunknum, sender, receiver, data, hash, prevhash,
		endofmsg, msgnum, endofstream, endofconv
	FROM chunks
	WHERE convid=?1
	ORDER BY seqnum ASC;
	`)
}

func (q *getConversationChunksQuery) Many(ctx context.Context, tx *sql.Tx, conversationID types.ConversationID) iter.Seq2[*types.Chunk, error] {
	return func(yield func(*types.Chunk, error) bool) {
		rows, err := q.Stmt(ctx, tx).QueryContext(ctx, conversationID)
		if err != nil {
			_ = yield(nil, err)
			return
		}
		defer func() { _ = rows.Close() }()

		for rows.Next() {
			chunk := types.Chunk{ConversationID: conversationID}

			err = rows.Scan(
				&chunk.SequenceNumber,
				&chunk.Slot,
				&chunk.ChunkNumber,
				&chunk.Sender,
				&chunk.Receiver,
				&chunk.Data,
				&chunk.HashSoFar,
				&chunk.PreviousHash,
				&chunk.EndOfMessage,
				&chunk.MsgNumber,
				&chunk.EndOfStream,
				&chunk.EndOfConversation,
			)
			if err != nil {
				_ = yield(nil, err)
				return
			}

			if !yield(&chunk, nil) {
				return
			}
		}

		if err := rows.Err(); err != nil {
			_ = yield(nil, err)
		}
	}
}

type identifyChunkByContentQuery struct{ queryBase }

func (q *identifyChunkByContentQuery) Prepare(ctx context.Context, db *sql.DB) error {
	return q.queryBase.Prepare(ctx, db, `
	SELECT
		seqnum, convid, slot, chunknum, sender, receiver, data,
		prevhash, endofmsg, msgnum, endofstream, endofconv
	FROM chunks
	WHERE seqnum>=?1 AND hash=?2
	ORDER BY seqnum ASC;
	`)
}

func (q *identifyChunkByContentQuery) Query(ctx context.Context, tx *sql.Tx, sig ContentSignature) (*sql.Rows, error) {
	return q.Stmt(ctx, tx).QueryContext(ctx,
		sig.MinSequenceNumber,
		sig.HashSoFar,
	)
}

func (q *identifyChunkByContentQuery) ScanRows(rows *sql.Rows, chunk *types.Chunk) error {
	return rows.Scan(
		&chunk.SequenceNumber,
		&chunk.ConversationID,
		&chunk.Slot,
		&chunk.ChunkNumber,
		&chunk.Sender,
		&chunk.Receiver,
		&chunk.Data,
		&chunk.PreviousHash,
		&chunk.EndOfMessage,
		&chunk.MsgNumber,
		&chunk.EndOfStream,
		&chunk.EndOfConversation,
	)
}

func (q *identifyChunkByContentQuery) Many(ctx context.Context, tx *sql.Tx, sig ContentSignature) iter.Seq2[*types.Chunk, error] {
	return func(yield func(*types.Chunk, error) bool) {
		rows, err := q.Query(ctx, tx, sig)
		if err != nil {
			_ = yield(nil, err)
			return
		}
		defer func() { _ = rows.Close() }()

		for rows.Next() {
			chunk := types.Chunk{HashSoFar: sig.HashSoFar}
			if err := q.ScanRows(rows, &chunk); err != nil {
				_ = yield(nil, err)
				return
			}

			if !yield(&chunk, nil) {
				return
			}
		}

		if err := rows.Err(); err != nil {
			_ = yield(nil, err)
			return
		}
	}
}

type identifyChunkByContentAndConversationIDQuery struct{ queryBase }

func (q *identifyChunkByContentAndConversationIDQuery) Prepare(ctx context.Context, db *sql.DB) error {
	return q.queryBase.Prepare(ctx, db, `
	SELECT
		seqnum, slot, chunknum, sender, receiver, data,
		prevhash, endofmsg, msgnum, endofstream, endofconv
	FROM chunks
	WHERE seqnum>=?1 AND convid=?2 AND hash=?3
	ORDER BY seqnum ASC;
	`)
}

func (q *identifyChunkByContentAndConversationIDQuery) Query(ctx context.Context, tx *sql.Tx, sig ContentSignature) (*sql.Rows, error) {
	return q.Stmt(ctx, tx).QueryContext(ctx,
		sig.MinSequenceNumber,
		sig.ConversationID,
		sig.HashSoFar,
	)
}

func (q *identifyChunkByContentAndConversationIDQuery) ScanRows(rows *sql.Rows, chunk *types.Chunk) error {
	return rows.Scan(
		&chunk.SequenceNumber,
		&chunk.Slot,
		&chunk.ChunkNumber,
		&chunk.Sender,
		&chunk.Receiver,
		&chunk.Data,
		&chunk.PreviousHash,
		&chunk.EndOfMessage,
		&chunk.MsgNumber,
		&chunk.EndOfStream,
		&chunk.EndOfConversation,
	)
}

func (q *identifyChunkByContentAndConversationIDQuery) Many(ctx context.Context, tx *sql.Tx, sig ContentSignature) iter.Seq2[*types.Chunk, error] {
	return func(yield func(*types.Chunk, error) bool) {
		rows, err := q.Query(ctx, tx, sig)
		if err != nil {
			_ = yield(nil, err)
			return
		}
		defer func() { _ = rows.Close() }()

		for rows.Next() {
			chunk := types.Chunk{HashSoFar: sig.HashSoFar, ConversationID: sig.ConversationID}
			if err := q.ScanRows(rows, &chunk); err != nil {
				_ = yield(nil, err)
				return
			}

			if !yield(&chunk, nil) {
				return
			}
		}

		if err := rows.Err(); err != nil {
			_ = yield(nil, err)
			return
		}
	}
}

type identifyNextChunkByDirectionQuery struct{ queryBase }

func (q *identifyNextChunkByDirectionQuery) Prepare(ctx context.Context, db *sql.DB) error {
	return q.queryBase.Prepare(ctx, db, `
	SELECT seqnum, convid, msgnum, chunknum, data, hash, endofmsg, endofstream, endofconv
	FROM chunks
	WHERE
		seqnum   >= ?1 AND
		slot      = ?2 AND
		prevhash  = ?3 AND
		sender    = ?4 AND
		receiver  = ?5
	ORDER BY seqnum ASC;
	`)
}

func (q *identifyNextChunkByDirectionQuery) Many(ctx context.Context, tx *sql.Tx, sig DirectionSignature) iter.Seq2[*types.Chunk, error] {
	return func(yield func(*types.Chunk, error) bool) {
		rows, err := q.Stmt(ctx, tx).QueryContext(ctx,
			sig.MinSequenceNumber,
			sig.Slot,
			sig.PreviousHash,
			sig.Sender,
			sig.Receiver,
		)
		if err != nil {
			_ = yield(nil, err)
			return
		}
		defer func() { _ = rows.Close() }()

		for rows.Next() {
			chunk := types.Chunk{
				Slot:         sig.Slot,
				Sender:       sig.Sender,
				Receiver:     sig.Receiver,
				PreviousHash: sig.PreviousHash,
			}
			err := rows.Scan(
				&chunk.SequenceNumber,
				&chunk.ConversationID,
				&chunk.MsgNumber,
				&chunk.ChunkNumber,
				&chunk.Data,
				&chunk.HashSoFar,
				&chunk.EndOfMessage,
				&chunk.EndOfStream,
				&chunk.EndOfConversation,
			)

			if err != nil {
				_ = yield(nil, err)
				return
			}

			if !yield(&chunk, nil) {
				return
			}
		}

		if err := rows.Err(); err != nil {
			_ = yield(nil, err)
			return
		}
	}
}

type getChunkQuery struct{ queryBase }

func (q *getChunkQuery) Prepare(ctx context.Context, db *sql.DB) error {
	return q.queryBase.Prepare(ctx, db, `
	SELECT
		convid, slot, chunknum, sender, receiver, data, hash, prevhash,
		endofmsg, msgnum, endofstream, endofconv
	FROM chunks
	WHERE seqnum = ?1
	LIMIT 1;
	`)
}

func (q *getChunkQuery) One(ctx context.Context, tx *sql.Tx, sequenceNumber types.SequenceNumber) (*types.Chunk, error) {
	rows, err := q.Stmt(ctx, tx).QueryContext(ctx, sequenceNumber)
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

	chunk := types.Chunk{SequenceNumber: sequenceNumber}
	err = rows.Scan(
		&chunk.ConversationID,
		&chunk.Slot,
		&chunk.ChunkNumber,
		&chunk.Sender,
		&chunk.Receiver,
		&chunk.Data,
		&chunk.HashSoFar,
		&chunk.PreviousHash,
		&chunk.EndOfMessage,
		&chunk.MsgNumber,
		&chunk.EndOfStream,
		&chunk.EndOfConversation,
	)
	if err != nil {
		return nil, err
	}

	return &chunk, nil
}

type getChunkCountQuery struct{ queryBase }

func (q *getChunkCountQuery) Prepare(ctx context.Context, db *sql.DB) error {
	return q.queryBase.Prepare(ctx, db, `SELECT COUNT(seqnum) FROM chunks;`)
}

func (q *getChunkCountQuery) One(ctx context.Context, tx *sql.Tx) (int64, error) {
	rows, err := q.Stmt(ctx, tx).QueryContext(ctx)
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

type getFinalSequenceNumberQuery struct{ queryBase }

func (q *getFinalSequenceNumberQuery) Prepare(ctx context.Context, db *sql.DB) error {
	return q.queryBase.Prepare(ctx, db, `SELECT COALESCE(MAX(seqnum), 0) FROM chunks;`)
}

func (q *getFinalSequenceNumberQuery) One(ctx context.Context, tx *sql.Tx) (types.SequenceNumber, error) {
	rows, err := q.Stmt(ctx, tx).QueryContext(ctx)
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

	var maxSequenceNumber int64
	err = rows.Scan(&maxSequenceNumber)
	if err != nil {
		return 0, err
	}

	return types.SequenceNumber(maxSequenceNumber), nil
}
