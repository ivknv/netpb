package replay

import (
	"bytes"
	"context"
	"log/slog"
	"sync/atomic"

	"github.com/ivknv/netpb/pkg/database"
)

type ConversationReplayDirection int32

const (
	// Neither [ConverstaionReplay.Read] nor [ConverstaionReplay.Write] are expected
	ConversationReplayDirectionNone ConversationReplayDirection = 0

	// [ConverstaionReplay.Read] is expected
	ConversationReplayDirectionRecv ConversationReplayDirection = 1

	// [ConverstaionReplay.Write] is expected
	ConversationReplayDirectionSend ConversationReplayDirection = 2

	// Either [Conversation.Read] or [ConverstaionReplay.Write] are expected
	ConversationReplayDirectionEither ConversationReplayDirection = ConversationReplayDirectionSend | ConversationReplayDirectionRecv
)

// [ConversationReplay] manages the replay of a single bidirectional conversation.
// It behaves a lot like [io.ReadWriter].
//
// A conversation alternates between outgoing messages (client to server) and
// incoming messages (server to client). Callers begin each message with either
// [ConversationReplay.BeginSend] or [ConversationReplay.BeginRecv], then use
// [ConversationReplay.Write] and [ConversationReplay.Read] to exchange data.
// [ConversationReplay.FinalizeWrite] terminates the current outgoing message.
//
// On the first outgoing message, the conversation is automatically identified by
// matching incoming data against recorded chunks. Once identified, subsequent
// data is verified chunk-by-chunk against the recording.
//
// [ConversationReplay.IsOver] reports whether all messages in the conversation
// have been replayed. The caller must call [ConversationReplay.Close] to
// release resources when done.
//
// [ConversationReplay.Close] is called automatically when the end of
// conversation is detected during reading/writing. If the conversation does
// not reach the end, it must be closed explicitly.
//
// Concurrent use of [ConversationReplay] will likely cause replay errors but
// is safe in terms of undefined behavior.
type ConversationReplay struct {
	session              *ReplaySession
	conversationReplayID int64
	clientRole           string
	serverRole           string
	label                string
	chunkCh              atomic.Value
	chunkSize            int
	logger               *slog.Logger
	started              atomic.Bool

	sendSide conversationReplaySendSide
	recvSide conversationReplayRecvSide
}

func newConversationReplay(
	session *ReplaySession,
	conversationReplayID int64,
	clientRole string,
	serverRole string,
	label string,
) *ConversationReplay {
	logger := session.logger.With("conversationReplayID", conversationReplayID)

	conversationReplay := ConversationReplay{
		session:              session,
		conversationReplayID: conversationReplayID,
		clientRole:           clientRole,
		serverRole:           serverRole,
		label:                label,
		chunkSize:            session.ChunkSize(),
		logger:               logger,

		sendSide: conversationReplaySendSide{
			buf:        bytes.NewBuffer(make([]byte, 0)),
			clientRole: clientRole,
			serverRole: serverRole,
			label:      label,
			chunkSize:  session.ChunkSize(),
			logger:     logger.With("side", "send"),
			session:    session,
		},
		recvSide: conversationReplayRecvSide{
			buf:        bytes.NewBuffer(make([]byte, 0)),
			clientRole: clientRole,
			serverRole: serverRole,
			label:      label,
			chunkSize:  session.ChunkSize(),
			logger:     logger.With("side", "recv"),
			session:    session,
		},
	}

	conversationReplay.sendSide.onMatch = conversationReplay.onMatch
	conversationReplay.recvSide.onMatch = conversationReplay.onMatch
	conversationReplay.sendSide.onNextChunkRequested = conversationReplay.onNextChunkRequested
	conversationReplay.recvSide.onNextChunkRequested = conversationReplay.onNextChunkRequested

	return &conversationReplay
}

// Get current conversation replay's direction.
func (r *ConversationReplay) Direction() ConversationReplayDirection {
	if !r.started.Load() {
		return ConversationReplayDirectionEither
	}

	if r.sendSide.IsActive() {
		return ConversationReplayDirectionSend
	}

	if r.recvSide.IsActive() {
		return ConversationReplayDirectionRecv
	}

	return ConversationReplayDirectionNone
}

// Prepares the conversation for a matching an outgoing message. It creates a
// [OutgoingMessageMatcher] that will match incoming data against recorded chunks
// to identify the conversation.
//
// Must be called before the first [ConversationReplay.Write].
//
// May return a database error if a read transaction cannot be started.
func (r *ConversationReplay) BeginSend() error {
	r.started.Store(true)

	return r.sendSide.Begin()
}

// Prepares the conversation for an incoming message. It queries the
// database for an incoming message matching the (server, agent) role pair.
//
// Must be called before the first [ConversationReplay.Read].
//
// Possible errors:
//   - [ErrNoMatchingMessage] if there are no incoming messages available to replay
//     for the given role pair. Whether or not this is a replay failure is up
//     for interpretation by the client. This error can be used as a sentinel
//     value to detect end of data gracefully (nothing more to receive).
//
// May also return database or context errors.
func (r *ConversationReplay) BeginRecv() error {
	// Automatically close the [ConversationReplay] instance if we detect it's over
	defer r.autoClose()

	r.started.Store(true)

	return r.recvSide.Begin()
}

// Prepares the conversation for either send- or incoming message. It queries the
// database for a message matching the (server, agent) role pair.
//
// Possible errors:
//   - [ErrNoMatchingMessage] if there are no messages available to replay for the
//     given role pair. Whether or not this is a replay failure is up for
//     interpretation by the client. This error can be used as a sentinel value
//     to detect end of data gracefully (nothing more to receive).
//
// May also return database or context errors.
func (r *ConversationReplay) BeginAny() error {
	// Automatically close the [ConversationReplay] instance if we detect it's over
	defer r.autoClose()

	r.started.Store(true)

	r.logger.Debug(
		"Matching conversation by initial roles",
		"clientRole", r.clientRole,
		"serverRole", r.serverRole,
	)

	sig := database.AnyMessageSignature{
		ServerRole: r.serverRole,
		AgentRole:  r.clientRole,
		Label:      r.label,
	}

	var chunkCh chan database.Chunk
	for {
		chunk, err := r.session.matchAnyMsg(sig)
		if err != nil {
			return err
		}

		chunkCh = r.session.ClaimConversation(sig, chunk)

		if chunkCh == nil {
			r.logger.Debug(
				"Retrying any message match due to conflict (conversation already claimed)",
				"SequenceNumber", chunk.SequenceNumber,
				"ConversationID", chunk.ConversationID,
				"MsgID", chunk.MsgID,
				"ChunkNumber", chunk.ChunkNumber,
				"Sender", chunk.Sender,
				"Receiver", chunk.Receiver,
				"clientRole", r.clientRole,
				"serverRole", r.serverRole,
			)

			sig.MinConversationID = chunk.ConversationID + 1
		} else {
			r.onMatch(chunkCh)

			if chunk.Sender == r.clientRole {
				if err := r.sendSide.OnPostMatchPhase(chunk.SequenceNumber); err != nil {
					return err
				}
			} else {
				r.recvSide.OnPostMatchPhase()
			}
			break
		}
	}

	return nil
}

// Reads replayed response data into buf. It behaves similarly to
// [io.Reader]: it returns the number of bytes read, and [io.EOF] when all
// recorded data from the server role has been exhausted.
//
// Read blocks if the internal buffer is empty but more chunks are expected
// — it waits for the next chunk from the database, subject to the session's
// stall timeout.
//
// Returns [ErrStall] if the session stalls while waiting for a chunk.
// May also return context errors from the session.
func (r *ConversationReplay) Read(buf []byte) (int, error) {
	// Automatically close the [ConversationReplay] instance if we detect it's over
	defer r.autoClose()

	return r.recvSide.Read(buf)
}

// Write handles incoming outgoing message data. It serves two phases:
//
//  1. Conversation identification — until the conversation is identified
//     (only on the first outgoing message), Write hashes the data and queries
//     the database to find a matching recorded message.
//  2. Data verification — once identified, Write buffers the remaining data
//     and verifies it chunk-by-chunk against the recorded message.
//
// The number of bytes consumed from buf is returned as n. Callers must
// always check n, even when an error is returned, as partial progress
// may have been made.
//
// Errors are grouped by phase:
//
// Phase 1 (identification):
//   - [ErrNoMatchingMessage] — the data does not match any recorded message.
//   - [ErrMessageMismatch] — the conversation's direction is inconsistent
//     (e.g., Write called during an incoming message).
//
// Phase 2 (verification):
//   - [ErrMessageMismatch] — buffered data does not match the recorded chunk.
//   - [ErrStall] — the session stalled while advancing to the next chunk.
//
// All of these errors are terminal: the conversation must be abandoned and the
// session should be cancelled. Phase 2 errors indicate the application under
// test produced unexpected output.
//
// Database and context errors may also be returned at any point.
func (r *ConversationReplay) Write(buf []byte) (int, error) {
	// Automatically close the [ConversationReplay] instance if we detect it's over
	defer r.autoClose()

	return r.sendSide.Write(buf)
}

// Signals the end of the current outgoing message. It flushes any
// remaining buffered data and verifies it against the recorded message.
//
// If the conversation has not yet been identified (no prior successful
// [ConversationReplay.Write] identified a match), FinalizeWrite first
// attempts to match the accumulated data.
//
// Must be called after the last [ConversationReplay.Write] for the current
// outgoing message.
//
// Returns:
//   - [ErrNoMatchingMessage] — accumulated data does not match any recorded message.
//   - [ErrMessageMismatch] — buffered data does not match the recorded message,
//     or the conversation's direction is inconsistent.
//   - [ErrStall] — the session stalled while advancing chunks.
//
// Database and context errors may also be returned.
func (r *ConversationReplay) FinalizeWrite() error {
	// Automatically close the [ConversationReplay] instance if we detect it's over
	defer r.autoClose()

	return r.sendSide.FinalizeWrite()
}

// Get ID of the conversation replay. This is a separate ID completely unrelated
// to [ConversationReplay.ConversationID].
func (r *ConversationReplay) ConversationReplayID() int64 {
	return r.conversationReplayID
}

// Check if the conversation is over.
func (r *ConversationReplay) IsOver() bool {
	return r.Direction() == ConversationReplayDirectionNone
}

// Get the server's role in this conversation replay.
func (r *ConversationReplay) ServerRole() string {
	return r.serverRole
}

// Get the client's role in this conversation replay.
func (r *ConversationReplay) ClientRole() string {
	return r.clientRole
}

// Close the conversation replay. It should not be used in any way afterwards.
func (r *ConversationReplay) Close() error {
	defer r.session.deleteConversationReplay(r.conversationReplayID)

	r.logger.Debug("Closing ConversationReplay")

	firstErr := r.sendSide.Close()

	if err := r.recvSide.Close(); err != nil && firstErr == nil {
		firstErr = err
	}

	return firstErr
}

func (r *ConversationReplay) autoClose() {
	if r.IsOver() {
		r.logger.Debug("autoClose() triggered")
		_ = r.Close()
	}
}

func (r *ConversationReplay) onMatch(chunkCh chan database.Chunk) {
	r.chunkCh.Store(chunkCh)
}

func (r *ConversationReplay) onNextChunkRequested() (*database.Chunk, error) {
	r.logger.Debug("Next chunk requested")

	r.session.stallDeadline.Stall()
	defer r.session.stallDeadline.Unstall()

	if err := r.sendSide.AckChunk(); err != nil {
		return nil, err
	}

	if err := r.recvSide.AckChunk(); err != nil {
		return nil, err
	}

	chunk, ok := <-r.getChunkChannel()

	if !ok {
		err := context.Cause(r.session.Context())
		if err != nil && err != context.Canceled {
			return nil, err
		}

		r.sendSide.AcceptChunk(nil)
		r.recvSide.AcceptChunk(nil)

		return nil, nil
	}

	r.sendSide.AcceptChunk(&chunk)
	r.recvSide.AcceptChunk(&chunk)

	return &chunk, nil
}

func (r *ConversationReplay) getChunkChannel() chan database.Chunk {
	chunkCh := r.chunkCh.Load()
	if chunkCh != nil {
		return chunkCh.(chan database.Chunk)
	}

	return nil
}
