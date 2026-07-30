package database

import (
	"context"
	"database/sql"
	"fmt"
	"runtime/debug"

	"github.com/ivknv/netpb/pkg/types"
)

type addChunkQuery struct{ queryBase }

func (q *addChunkQuery) Prepare(ctx context.Context, db *sql.DB) error {
	return q.queryBase.Prepare(ctx, db, `
	INSERT INTO chunks(
		seqnum, streamid, slot, msgid, chunknum, sender, receiver, data, hash, endofmsg,
		msgnum, endofstream, endofconv
	)
	VALUES(?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13);
	`)
}

func (q *addChunkQuery) Exec(ctx context.Context, tx *sql.Tx, chunk Chunk) error {
	_, err := q.Stmt(ctx, tx).ExecContext(
		ctx,
		chunk.SequenceNumber,
		chunk.StreamID,
		chunk.Slot,
		chunk.MsgID,
		chunk.ChunkNumber,
		chunk.Sender,
		chunk.Receiver,
		[]byte(chunk.Data),
		chunk.HashSoFar,
		chunk.EndOfMessage,
		chunk.MsgNumber,
		chunk.EndOfStream,
		chunk.EndOfConversation,
	)
	return err
}

type backfillMsgHashQuery struct{ queryBase }

func (q *backfillMsgHashQuery) Prepare(ctx context.Context, db *sql.DB) error {
	return q.queryBase.Prepare(ctx, db, `UPDATE chunks SET msghash=?1 WHERE msgid=?2;`)
}

func (q *backfillMsgHashQuery) Exec(ctx context.Context, tx *sql.Tx, hash string, msgID types.MessageID) error {
	_, err := q.Stmt(ctx, tx).ExecContext(ctx, hash, msgID)
	return err
}

type getMessageLengthQuery struct{ queryBase }

func (q *getMessageLengthQuery) Prepare(ctx context.Context, db *sql.DB) error {
	return q.queryBase.Prepare(ctx, db, `SELECT length FROM message_info WHERE msgid=?1 LIMIT 1;`)
}

func (q *getMessageLengthQuery) One(ctx context.Context, tx *sql.Tx, msgID types.MessageID) (int64, error) {
	rows, err := q.Stmt(ctx, tx).QueryContext(ctx, msgID)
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

type getAllChunksQuery struct{ queryBase }

func (q *getAllChunksQuery) Prepare(ctx context.Context, db *sql.DB) error {
	return q.queryBase.Prepare(ctx, db, `
	SELECT
		seqnum, streamid, slot, msgid, chunknum, sender, receiver, data, hash,
		endofmsg, msgnum, endofstream, endofconv
	FROM chunks
	ORDER BY seqnum ASC;
	`)
}

func (q *getAllChunksQuery) Many(ctx context.Context, tx *sql.Tx) <-chan ChunkOrError {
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

		rows, err := q.Stmt(ctx, tx).QueryContext(ctx)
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
				&chunk.Slot,
				&chunk.MsgID,
				&chunk.ChunkNumber,
				&chunk.Sender,
				&chunk.Receiver,
				&chunk.Data,
				&chunk.HashSoFar,
				&chunk.EndOfMessage,
				&chunk.MsgNumber,
				&chunk.EndOfStream,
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
	}()

	return ch
}

type getStreamChunksQuery struct{ queryBase }

func (q *getStreamChunksQuery) Prepare(ctx context.Context, db *sql.DB) error {
	return q.queryBase.Prepare(ctx, db, `
	SELECT seqnum, slot, msgid, chunknum, sender, receiver, data, hash, endofmsg, msgnum, endofstream, endofconv
	FROM chunks
	WHERE streamid=?1
	ORDER BY seqnum ASC;
	`)
}

func (q *getStreamChunksQuery) Many(ctx context.Context, tx *sql.Tx, streamID types.StreamID) <-chan ChunkOrError {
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

		rows, err := q.Stmt(ctx, tx).QueryContext(ctx, streamID)
		if err != nil {
			trySend(ChunkOrError{Err: err})
			return
		}
		defer func() { _ = rows.Close() }()

		for rows.Next() {
			chunk := Chunk{StreamID: streamID}

			err = rows.Scan(
				&chunk.SequenceNumber,
				&chunk.Slot,
				&chunk.MsgID,
				&chunk.ChunkNumber,
				&chunk.Sender,
				&chunk.Receiver,
				&chunk.Data,
				&chunk.HashSoFar,
				&chunk.EndOfMessage,
				&chunk.MsgNumber,
				&chunk.EndOfStream,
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
	}()

	return ch
}

type backfillMessageInfoQuery struct{ queryBase }

func (q *backfillMessageInfoQuery) Prepare(ctx context.Context, db *sql.DB) error {
	return q.queryBase.Prepare(ctx, db, `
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
}

func (q *backfillMessageInfoQuery) Exec(
	ctx context.Context,
	tx *sql.Tx,
	msgID types.MessageID,
	streamID types.StreamID,
	sender types.Sender,
	receiver types.Receiver,
) error {
	_, err := q.Stmt(ctx, tx).ExecContext(ctx, msgID, streamID, sender, receiver)
	return err
}

type indexStreamMessagesQuery struct{ queryBase }

func (q *indexStreamMessagesQuery) Prepare(ctx context.Context, db *sql.DB) error {
	return q.queryBase.Prepare(ctx, db, `
	UPDATE chunks SET msgnum=idx-1 FROM (
		SELECT msgid AS ranked_msgid, ROW_NUMBER() OVER (ORDER BY seqnum) as idx
		FROM chunks
		WHERE streamid=?1 AND chunknum=0
	) WHERE msgid=ranked_msgid AND streamid=?1;
	`)
}

func (q *indexStreamMessagesQuery) Exec(ctx context.Context, tx *sql.Tx, streamID types.StreamID) error {
	_, err := q.Stmt(ctx, tx).ExecContext(ctx, streamID)
	return err
}

type endStreamQuery struct{ queryBase }

func (q *endStreamQuery) Prepare(ctx context.Context, db *sql.DB) error {
	return q.queryBase.Prepare(ctx, db, `
	UPDATE chunks
	SET endofstream = 1
	WHERE streamid = ?1 AND seqnum=(
		SELECT seqnum FROM chunks WHERE streamid=?1 ORDER BY seqnum DESC LIMIT 1
	);
	`)
}

func (q *endStreamQuery) Exec(ctx context.Context, tx *sql.Tx, streamID types.StreamID) error {
	_, err := q.Stmt(ctx, tx).ExecContext(ctx, streamID)
	return err
}

type endConversationQuery struct{ queryBase }

func (q *endConversationQuery) Prepare(ctx context.Context, db *sql.DB) error {
	return q.queryBase.Prepare(ctx, db, `
	UPDATE chunks
	SET endofconv = 1
	WHERE streamid = ?1 AND seqnum=(
		SELECT seqnum FROM chunks WHERE streamid=?1 ORDER BY seqnum DESC LIMIT 1
	);
	`)
}

func (q *endConversationQuery) Exec(ctx context.Context, tx *sql.Tx, conversationID types.ConversationID) error {
	_, err := q.Stmt(ctx, tx).ExecContext(ctx, conversationID)
	return err
}

type identifyStreamByContentQuery struct{ queryBase }

func (q *identifyStreamByContentQuery) Prepare(ctx context.Context, db *sql.DB) error {
	return q.queryBase.Prepare(ctx, db, `
	SELECT
		seqnum, streamid, slot, msgid, chunknum, sender, receiver, data,
		endofmsg, msgnum, endofstream, endofconv, msghash
	FROM chunks
	WHERE seqnum>=?1 AND streamid>=?2 AND hash=?3
	ORDER BY seqnum ASC;
	`)
}

func (q *identifyStreamByContentQuery) Query(ctx context.Context, tx *sql.Tx, sig ContentSignature) (*sql.Rows, error) {
	return q.Stmt(ctx, tx).QueryContext(ctx,
		sig.MinSequenceNumber,
		sig.MinStreamID,
		sig.HashSoFar,
	)
}

func (q *identifyStreamByContentQuery) ScanRows(rows *sql.Rows, chunk *Chunk, msgHash *string) error {
	return rows.Scan(
		&chunk.SequenceNumber,
		&chunk.StreamID,
		&chunk.Slot,
		&chunk.MsgID,
		&chunk.ChunkNumber,
		&chunk.Sender,
		&chunk.Receiver,
		&chunk.Data,
		&chunk.EndOfMessage,
		&chunk.MsgNumber,
		&chunk.EndOfStream,
		&chunk.EndOfConversation,
		msgHash,
	)
}

func (q *identifyStreamByContentQuery) One(ctx context.Context, tx *sql.Tx, sig ContentSignature) (*Chunk, error) {
	rows, err := q.Query(ctx, tx, sig)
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

	chunk := Chunk{HashSoFar: sig.HashSoFar}
	var msgHash string
	if err = q.ScanRows(rows, &chunk, &msgHash); err != nil {
		return nil, err
	}

	return &chunk, nil
}

type identifyStreamByDirectionQuery struct{ queryBase }

func (q *identifyStreamByDirectionQuery) Prepare(ctx context.Context, db *sql.DB) error {
	return q.queryBase.Prepare(ctx, db, `
	SELECT seqnum, streamid, slot, msgid, chunknum, data, hash, endofmsg, endofstream, endofconv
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
}

func (q *identifyStreamByDirectionQuery) One(ctx context.Context, tx *sql.Tx, sig DirectionSignature) (*Chunk, error) {
	rows, err := q.Stmt(ctx, tx).QueryContext(ctx,
		sig.MinSequenceNumber,
		sig.MinStreamID,
		sig.Sender,
		sig.Receiver,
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
		Sender:    sig.Sender,
		Receiver:  sig.Receiver,
		MsgNumber: 0,
	}
	err = rows.Scan(
		&chunk.SequenceNumber,
		&chunk.StreamID,
		&chunk.Slot,
		&chunk.MsgID,
		&chunk.ChunkNumber,
		&chunk.Data,
		&chunk.HashSoFar,
		&chunk.EndOfMessage,
		&chunk.EndOfStream,
		&chunk.EndOfConversation,
	)
	if err != nil {
		return nil, err
	}

	return &chunk, nil
}

type identifyMsgByDirectionWithHashQuery struct{ queryBase }

func (q *identifyMsgByDirectionWithHashQuery) Prepare(ctx context.Context, db *sql.DB) error {
	return q.queryBase.Prepare(ctx, db, `
	SELECT c2.seqnum, c2.streamid, c2.slot, c2.msgid, c2.data, c2.hash, c2.endofmsg, c2.msgnum, c2.endofstream, c2.endofconv
	FROM chunks AS c1
	INNER JOIN chunks AS c2 ON c2.msgnum = c1.msgnum + 1
	WHERE
		c1.hash = ?2  AND
		c1.endofmsg=1 AND

		c2.seqnum >= ?1  AND
		c2.sender = ?3   AND
		c2.receiver = ?4 AND
		c2.chunknum = 0
	ORDER BY c1.seqnum ASC, c2.seqnum ASC
	LIMIT 1;
	`)
}

func (q *identifyMsgByDirectionWithHashQuery) One(ctx context.Context, tx *sql.Tx, sig DirectionWithHashSignature) (*Chunk, error) {
	rows, err := q.Stmt(ctx, tx).QueryContext(ctx,
		sig.MinSequenceNumber,
		sig.HashSoFar,
		sig.Sender,
		sig.Receiver,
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

	chunk := Chunk{Sender: sig.Sender, Receiver: sig.Receiver}
	err = rows.Scan(
		&chunk.SequenceNumber,
		&chunk.StreamID,
		&chunk.Slot,
		&chunk.MsgID,
		&chunk.Data,
		&chunk.HashSoFar,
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

type identifyStreamByPeersQuery struct{ queryBase }

func (q *identifyStreamByPeersQuery) Prepare(ctx context.Context, db *sql.DB) error {
	return q.queryBase.Prepare(ctx, db, `
	SELECT seqnum, streamid, slot, msgid, chunknum, sender, receiver, data, hash, endofmsg, endofstream, endofconv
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
}

func (q *identifyStreamByPeersQuery) One(ctx context.Context, tx *sql.Tx, sig PeerSignature) (*Chunk, error) {
	rows, err := q.Stmt(ctx, tx).QueryContext(ctx,
		sig.MinSequenceNumber,
		sig.MinStreamID,
		sig.Peer1,
		sig.Peer2,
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
		&chunk.Slot,
		&chunk.MsgID,
		&chunk.ChunkNumber,
		&chunk.Sender,
		&chunk.Receiver,
		&chunk.Data,
		&chunk.HashSoFar,
		&chunk.EndOfMessage,
		&chunk.EndOfStream,
		&chunk.EndOfConversation,
	)
	if err != nil {
		return nil, err
	}

	return &chunk, nil
}

type getChunkQuery struct{ queryBase }

func (q *getChunkQuery) Prepare(ctx context.Context, db *sql.DB) error {
	return q.queryBase.Prepare(ctx, db, `
	SELECT streamid, slot, msgid, chunknum, sender, receiver, data, hash, endofmsg, msgnum, endofstream, endofconv
	FROM chunks
	WHERE seqnum = ?1
	LIMIT 1;
	`)
}

func (q *getChunkQuery) One(ctx context.Context, tx *sql.Tx, sequenceNumber types.SequenceNumber) (*Chunk, error) {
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

	chunk := Chunk{SequenceNumber: sequenceNumber}
	err = rows.Scan(
		&chunk.StreamID,
		&chunk.Slot,
		&chunk.MsgID,
		&chunk.ChunkNumber,
		&chunk.Sender,
		&chunk.Receiver,
		&chunk.Data,
		&chunk.HashSoFar,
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

type getMinMessageLengthQuery struct{ queryBase }

func (q *getMinMessageLengthQuery) Prepare(ctx context.Context, db *sql.DB) error {
	return q.queryBase.Prepare(ctx, db,`
	SELECT length
	FROM message_info
	WHERE
		seqnum >= ?1   AND
		streamid >= ?2 AND
		sender=?3      AND
		receiver=?4    AND
		length >= ?5
	ORDER BY length ASC
	LIMIT 1;
	`)
}

func (q *getMinMessageLengthQuery) One(ctx context.Context, tx *sql.Tx, signature MinMessageLengthSignature) (int64, error) {
	rows, err := q.Stmt(ctx, tx).QueryContext(
		ctx,
		signature.MinSequenceNumber,
		signature.MinStreamID,
		signature.Sender,
		signature.Receiver,
		signature.MinLength,
	)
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
