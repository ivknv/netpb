package database

import (
	"context"
	"database/sql"
	"errors"
	"fmt"

	"github.com/ivknv/netpb/pkg/types"
	sqlite "modernc.org/sqlite"
	sqlitelib "modernc.org/sqlite/lib"
)

// [ErrStreamIsAmbiguous] is returned when a query matches more than one
// recorded stream. This occurs when two streams start with identical
// data and more information is needed to disambiguate.
var ErrStreamIsAmbiguous = errors.New("there are multiple matching streams")

// Returned by [PlaybookTx.GetMessageLength] and
// [PlaybookTx.GetMinMessageLength] when a message is not found
var ErrMessageNotFound = errors.New("message not found")

// Returned by [OpenPlaybook] when database cannot be opened.
var ErrCannotOpen = errors.New("cannot open database")

// [Playbook] provides read and write access to a recorded session stored
// in a SQLite database. Use [OpenPlaybook] to open an existing database
// or create a new one.
//
// [Playbook] is safe for concurrent use, but transactions
// ([PlaybookTx]) are not.
type Playbook struct {
	chunkSize int

	db *sql.DB

	addChunkQuery                       addChunkQuery
	backfillMsgHashQuery                backfillMsgHashQuery
	getMessageLengthQuery               getMessageLengthQuery
	getMinMessageLengthQuery            getMinMessageLengthQuery
	getAllChunksQuery                   getAllChunksQuery
	getStreamChunksQuery                getStreamChunksQuery
	backfillMessageInfoQuery            backfillMessageInfoQuery
	indexStreamMessagesQuery            indexStreamMessagesQuery
	endStreamQuery                      endStreamQuery
	endConversationQuery                endConversationQuery
	identifyStreamByContentQuery        identifyStreamByContentQuery
	identifyStreamByDirectionQuery      identifyStreamByDirectionQuery
	identifyMsgByDirectionWithHashQuery identifyMsgByDirectionWithHashQuery
	identifyStreamByPeersQuery          identifyStreamByPeersQuery
	getChunkQuery                       getChunkQuery
	getChunkCountQuery                  getChunkCountQuery
}

// [PlaybookTx] is a database transaction. All read and write operations
// on chunks happen within a transaction.
//
// [PlaybookTx] is not safe for concurrent use.
type PlaybookTx struct {
	pb *Playbook
	tx *sql.Tx
}

// [Chunk] represents a single fixed-size data unit within a message. Every
// chunk carries a rolling hash of all data up to and including this chunk in
// the message, enabling message matching during replay.
//
// If the chunk has EndOfMessage set to true, it may be shorter than the
// configured chunk size.
type Chunk struct {
	SequenceNumber    types.SequenceNumber // Monotonically increasing global sequence number
	StreamID          types.StreamID       // ID of the associated stream
	Slot              types.Slot           // Stream's slot number
	MsgID             types.MessageID      // ID of the associated message
	ChunkNumber       int64                // Zero-based index within the message
	Sender            types.Sender         // String that identifies the sender peer of this chunk/message
	Receiver          types.Receiver       // String that identifies the receiver peer of this chunk/message
	Data              string               // Data that is carried by the chunk
	HashSoFar         string               // hex-encoded 128-bit rolling hash of all data up to this chunk
	EndOfMessage      bool                 // True if this is the last chunk in the message
	MsgNumber         int64                // Message index within the stream
	EndOfStream       bool                 // True if this is the last chunk of the stream
	EndOfConversation bool                 // True if this is the last chunk of the conversation
}

// ChunkOrError pairs a [Chunk] with a potential error, for use in
// streaming chunk retrieval via [PlaybookTx.GetAllChunks].
type ChunkOrError struct {
	Chunk *Chunk
	Err   error
}

// Compare two [Chunk] instances for equality. Returns true if all fields are
// equal. Slice members are compared by value.
func (c Chunk) Equal(other Chunk) bool {
	return c.SequenceNumber == other.SequenceNumber &&
		c.StreamID == other.StreamID &&
		c.Slot == other.Slot &&
		c.MsgID == other.MsgID &&
		c.ChunkNumber == other.ChunkNumber &&
		c.Sender == other.Sender &&
		c.Receiver == other.Receiver &&
		c.Data == other.Data &&
		c.HashSoFar == other.HashSoFar &&
		c.MsgNumber == other.MsgNumber &&
		c.EndOfMessage == other.EndOfMessage &&
		c.EndOfStream == other.EndOfStream &&
		c.EndOfConversation == other.EndOfConversation
}

// [ContentSignature] is a signature used to match streams based on the rolling
// hash, which represents the stream's state at a particular point.
type ContentSignature struct {
	MinSequenceNumber types.SequenceNumber // Minimum sequence number to match
	MinStreamID       types.StreamID       // Minimum stream ID to match
	HashSoFar         string               // Hex-encoded rolling hash up to the current chunk to match
}

// [DirectionSignature] is a signature used to match the next stream based on
// sender and receiver columns. It does not take chunk content into account at
// all.
type DirectionSignature struct {
	MinSequenceNumber types.SequenceNumber // Minimum sequence number to match
	MinStreamID       types.StreamID       // Minimum stream ID to match
	Sender            types.Sender         // Exact sender string to match
	Receiver          types.Receiver       // Exact receiver string to match
}

// [DirectionWithHashSignature] is a signature used to match the next message
// based on sender, receiver and the hash of a previous chunk.
type DirectionWithHashSignature struct {
	MinSequenceNumber types.SequenceNumber // Minimum sequence number to match
	HashSoFar         string               // Hex-encoded rolling hash of the previous chunk to match
	Sender            types.Sender         // Exact sender string to match
	Receiver          types.Receiver       // Exact receiver string to match
}

// [PeerSignature] is a signature used to match the next stream based on peer
// names. Unlike [DirectionSignature], this signature does not take into account
// the direction of chunks. Either peer can be both sender or receiver. This is
// useful in cases when the protocol agent has no way of knowing of what the
// initial direction of the stream is supposed to be.
type PeerSignature struct {
	MinSequenceNumber types.SequenceNumber // Minimum sequence number to match
	MinStreamID       types.StreamID       // Minimum stream ID to match
	Peer1             types.PeerName       // Peer 1
	Peer2             types.PeerName       // Peer 2
}

// Signature to be used with [PlaybookTx.GetMinMessageLength].
type MinMessageLengthSignature struct {
	MinSequenceNumber types.SequenceNumber // Minimum sequence number to match
	MinStreamID       types.StreamID       // Minimum stream ID to match
	Sender            types.Sender         // Exact sender string to match
	Receiver          types.Receiver       // Exact receiver string to match
	MinLength         int64                // Minimum message length to consider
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
func OpenPlaybook(ctx context.Context, path string, defaultChunkSize int, create bool) (*Playbook, error) {
	d := Playbook{chunkSize: defaultChunkSize}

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

		d.chunkSize = chunkSize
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

func (d *Playbook) prepare(ctx context.Context) error {
	if err := d.addChunkQuery.Prepare(ctx, d.db); err != nil {
		return err
	}

	if err := d.backfillMsgHashQuery.Prepare(ctx, d.db); err != nil {
		return err
	}

	if err := d.backfillMessageInfoQuery.Prepare(ctx, d.db); err != nil {
		return err
	}

	if err := d.indexStreamMessagesQuery.Prepare(ctx, d.db); err != nil {
		return err
	}

	if err := d.getMessageLengthQuery.Prepare(ctx, d.db); err != nil {
		return err
	}

	if err := d.getMinMessageLengthQuery.Prepare(ctx, d.db); err != nil {
		return err
	}

	if err := d.endStreamQuery.Prepare(ctx, d.db); err != nil {
		return err
	}

	if err := d.endConversationQuery.Prepare(ctx, d.db); err != nil {
		return err
	}

	if err := d.identifyStreamByContentQuery.Prepare(ctx, d.db); err != nil {
		return err
	}

	if err := d.identifyStreamByDirectionQuery.Prepare(ctx, d.db); err != nil {
		return err
	}

	if err := d.identifyMsgByDirectionWithHashQuery.Prepare(ctx, d.db); err != nil {
		return err
	}

	if err := d.identifyStreamByPeersQuery.Prepare(ctx, d.db); err != nil {
		return err
	}

	if err := d.getAllChunksQuery.Prepare(ctx, d.db); err != nil {
		return err
	}

	if err := d.getStreamChunksQuery.Prepare(ctx, d.db); err != nil {
		return err
	}

	if err := d.getChunkQuery.Prepare(ctx, d.db); err != nil {
		return err
	}

	if err := d.getChunkCountQuery.Prepare(ctx, d.db); err != nil {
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

// A utility method that runs the specified function inside a transaction.
// Returns the result of calling f. The transaction is automatically rolled
// back after the function returns.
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

	if err := d.backfillMsgHashQuery.Close(); err != nil {
		return err
	}

	if err := d.backfillMessageInfoQuery.Close(); err != nil {
		return err
	}

	if err := d.indexStreamMessagesQuery.Close(); err != nil {
		return err
	}

	if err := d.getMessageLengthQuery.Close(); err != nil {
		return err
	}

	if err := d.getMinMessageLengthQuery.Close(); err != nil {
		return err
	}

	if err := d.endStreamQuery.Close(); err != nil {
		return err
	}

	if err := d.endConversationQuery.Close(); err != nil {
		return err
	}

	if err := d.identifyStreamByContentQuery.Close(); err != nil {
		return err
	}

	if err := d.identifyStreamByDirectionQuery.Close(); err != nil {
		return err
	}

	if err := d.identifyMsgByDirectionWithHashQuery.Close(); err != nil {
		return err
	}

	if err := d.identifyStreamByPeersQuery.Close(); err != nil {
		return err
	}

	if err := d.getAllChunksQuery.Close(); err != nil {
		return err
	}

	if err := d.getStreamChunksQuery.Close(); err != nil {
		return err
	}

	if err := d.getChunkQuery.Close(); err != nil {
		return err
	}

	if err := d.getChunkCountQuery.Close(); err != nil {
		return err
	}

	return nil
}

// Commit closes all prepared statements and commits the transaction.
// After Commit returns, the transaction must not be used.
//
// Returns a database error if a statement cannot be closed or the
// commit fails.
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
// Returns a database error if a statement cannot be closed or the
// rollback fails.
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

// Creates the database, its tables and indexes. Can be safely called multiple
// times. Once the table is created, it will enforce chunk size to match the
// value that was passed to [OpenPlaybook], even after the database is
// reopened. If there's a mismatch, database queries may fail.
//
// Returns a database error if the schema cannot be created.
func (d *Playbook) create(ctx context.Context) error {
	_, err := d.db.ExecContext(ctx, fmt.Sprintf(`
	CREATE TABLE IF NOT EXISTS chunks(
		seqnum      INTEGER PRIMARY KEY NOT NULL,
		streamid    INTEGER             NOT NULL,
		slot        INTEGER             NOT NULL,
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
		endofconv   INTEGER             NOT NULL CHECK(endofconv IN (0, 1))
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
		hash,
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
	`, d.chunkSize, d.chunkSize, d.chunkSize))
	return err
}

// Inserts a single chunk into the database. The chunk data must satisfy the
// schema constraints: data length must equal the configured chunk size (unless
// [Chunk.EndOfMessage] is true, in which case it may be smaller), and
// [Chunk.HashSoFar] must be exactly 32 characters.
//
// Returns a database error if the insert fails.
func (tx *PlaybookTx) AddChunk(ctx context.Context, chunk Chunk) error {
	if err := tx.pb.addChunkQuery.Exec(ctx, tx.tx, chunk); err != nil {
		return err
	}

	if chunk.EndOfMessage {
		return tx.finalizeMessage(ctx, chunk)
	}

	return nil
}

func (tx *PlaybookTx) finalizeMessage(ctx context.Context, lastMsgChunk Chunk) error {
	// here we just set msghash for all chunks within lastMsgChunk's message.

	if !lastMsgChunk.EndOfMessage {
		return errors.New("PlaybookTx.finalizeMessage(): lastMsgChunk must have EndOfMessage=true")
	}

	err := tx.pb.backfillMsgHashQuery.Exec(
		ctx,
		tx.tx,
		lastMsgChunk.HashSoFar,
		lastMsgChunk.MsgID,
	)
	if err != nil {
		return err
	}

	err = tx.pb.backfillMessageInfoQuery.Exec(
		ctx,
		tx.tx,
		lastMsgChunk.MsgID,
		lastMsgChunk.StreamID,
		lastMsgChunk.Sender,
		lastMsgChunk.Receiver,
	)

	return err
}

// FinalizeStream numbers messages in the stream and marks last
// chunk of the given stream as the end of the stream. This method
// should be called after the stream is fully written.
//
// Returns a database error if the update fails.
func (tx *PlaybookTx) FinalizeStream(ctx context.Context, streamID types.StreamID) error {
	if err := tx.pb.endStreamQuery.Exec(ctx, tx.tx, streamID); err != nil {
		return err
	}

	return tx.pb.indexStreamMessagesQuery.Exec(ctx, tx.tx, streamID)
}

// FinalizeConversation marks last chunk of the given conversation as the end
// of conversation. This method should be called after the conversation is
// fully written.
//
// Returns a database error if the update fails.
func (tx *PlaybookTx) FinalizeConversation(ctx context.Context, conversationID types.ConversationID) error {
	return tx.pb.endConversationQuery.Exec(ctx, tx.tx, conversationID)
}

// Queries the database for message length.
//
// If the message is not found, returns (0, [ErrMessageNotFound]), otherwise
// returns (message length in bytes, nil).
func (tx *PlaybookTx) GetMessageLength(ctx context.Context, msgID types.MessageID) (int64, error) {
	return tx.pb.getMessageLengthQuery.One(ctx, tx.tx, msgID)
}

// Queries the database for a minimum message length. This is intended to be
// used in cases when the protocol agent does not know where the message
// boundaries are. Getting minimum message length allows the protocol agent to
// progressively guess the expected message length during replay.
//
// If no message was not found, returns (0, [ErrMessageNotFound]), otherwise
// returns (message length in bytes, nil).
func (tx *PlaybookTx) GetMinMessageLength(ctx context.Context, signature MinMessageLengthSignature) (int64, error) {
	return tx.pb.getMinMessageLengthQuery.One(ctx, tx.tx, signature)
}

// Queries the database for a recorded chunk matching the specified rolling
// hash. It searches chunks with matching rolling hash that represents stream
// state at that chunk. It also filters by minimum sequence number and minimum
// stream ID. Results are sorted by sequence number in ascending order.
//
// This particular query is designed to match based on the first message only.
//
// If more than one chunk matches, [ErrStreamIsAmbiguous] is returned, unless
// they are part of identical messages.
//
// Returns the matched chunk on success or nil with no error if no match is
// found.
func (tx *PlaybookTx) MatchByFirstMessageContent(ctx context.Context, signature ContentSignature) (*Chunk, error) {
	rows, err := tx.pb.identifyStreamByContentQuery.Query(ctx, tx.tx, signature)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()

	var firstCandidate *Chunk
	var firstCandidateMsgHash string

	for rows.Next() {
		candidate := Chunk{HashSoFar: signature.HashSoFar}

		var candidateMsgHash string

		err := tx.pb.identifyStreamByContentQuery.ScanRows(
			rows,
			&candidate,
			&candidateMsgHash,
		)
		if err != nil {
			return nil, err
		}

		if firstCandidate == nil {
			firstCandidate = &candidate
			firstCandidateMsgHash = candidateMsgHash

			if candidate.EndOfMessage {
				break
			}
		} else {
			if candidateMsgHash != firstCandidateMsgHash {
				return nil, ErrStreamIsAmbiguous
			}
		}
	}

	if err := rows.Err(); err != nil {
		return nil, err
	}

	return firstCandidate, nil
}

// Queries the database for a recorded chunk matching the specified rolling
// hash. It searches chunks with matching rolling hash that represents stream
// state at that chunk. It also filters by minimum sequence number and minimum
// stream ID. Results are sorted by sequence number in ascending order.
//
// Returns the matched chunk on success or nil with no error if no match is
// found.
func (tx *PlaybookTx) MatchByContent(ctx context.Context, signature ContentSignature) (*Chunk, error) {
	return tx.pb.identifyStreamByContentQuery.One(ctx, tx.tx, signature)
}

// Queries the database for the first stream chunk matching the given
// signature. In this case streams are identified by peer name pair and
// sequence order rather than by content hash. It looks only for
// stream-starting messages. It can also filter by minimum sequence number and
// minimum stream ID. Results are sorted by sequence number in ascending
// order.
//
// Returns the matched chunk on success. Returns nil with no error if no match
// is found. Database errors may also be returned.
func (tx *PlaybookTx) MatchByDirection(ctx context.Context, signature DirectionSignature) (*Chunk, error) {
	return tx.pb.identifyStreamByDirectionQuery.One(ctx, tx.tx, signature)
}

// MatchByDirectionWithHash queries the database for the first message chunk
// matching the given signature. Results are sorted by sequence number in
// ascending order.
//
// Returns the matched chunk on success. Returns nil with no error if no match
// is found. Database errors may also be returned.
func (tx *PlaybookTx) MatchByDirectionWithHash(ctx context.Context, signature DirectionWithHashSignature) (*Chunk, error) {
	return tx.pb.identifyMsgByDirectionWithHashQuery.One(ctx, tx.tx, signature)
}

// Queries the database for the first matching stream starting message based
// on the specified peer names. The matching chunk's direction can be either
// outgoing or incoming. This method is useful for cases when the protocol
// agent doesn't have a way to tell what the initial direction of the stream is
// supposed to be. Like the other Match* methods, it can also filter by minimum
// sequence number and minimum stream ID. Results are sorted by sequence number
// in ascending order.
//
// Returns the matched chunk on success. Returns nil with no error if no match
// is found. Database errors may also be returned.
func (tx *PlaybookTx) MatchByPeerNames(ctx context.Context, signature PeerSignature) (*Chunk, error) {
	return tx.pb.identifyStreamByPeersQuery.One(ctx, tx.tx, signature)
}

// Reads all chunks from the database in sequence order and sends them to the
// channel as [ChunkOrError] values. The channel is closed when all chunks have
// been sent or an error occurs.
//
// Errors are communicated through the channel. If ctx is cancelled, the
// function stops sending and closes the channel.
func (tx *PlaybookTx) GetAllChunks(ctx context.Context) <-chan ChunkOrError {
	return tx.pb.getAllChunksQuery.Many(ctx, tx.tx)
}

// Reads stream chunks from the database in sequence order and sends them to the
// channel as [ChunkOrError] values. The channel is closed when all chunks have
// been sent or an error occurs.
//
// Errors are communicated through the channel. If ctx is cancelled, the
// function stops sending and closes the channel.
func (tx *PlaybookTx) GetStreamChunks(ctx context.Context, streamID types.StreamID) <-chan ChunkOrError {
	return tx.pb.getStreamChunksQuery.Many(ctx, tx.tx, streamID)
}

// GetChunk queries a single chunk by its sequence number. Returns the matching
// chunk on success, or nil with no error if no chunk has the given sequence
// number. Database errors may also be returned.
func (tx *PlaybookTx) GetChunk(ctx context.Context, sequenceNumber types.SequenceNumber) (*Chunk, error) {
	return tx.pb.getChunkQuery.One(ctx, tx.tx, sequenceNumber)
}

// GetChunkCount returns the total number of chunks in the database.
// Returns a database error if the query fails.
func (tx *PlaybookTx) GetChunkCount(ctx context.Context) (int64, error) {
	return tx.pb.getChunkCountQuery.One(ctx, tx.tx)
}
