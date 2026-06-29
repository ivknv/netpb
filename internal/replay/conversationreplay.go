package replay

import (
	"bytes"
	"context"
	"errors"
	"io"
	"log/slog"
	"sync"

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
// A conversation alternates between send-flows (client to server) and
// receive-flows (server to client). Callers begin each flow with either
// [ConversationReplay.BeginSend] or [ConversationReplay.BeginRecv], then use
// [ConversationReplay.Write] and [ConversationReplay.Read] to exchange data.
// [ConversationReplay.FinalizeWrite] terminates the current send-flow.
//
// On the first send-flow, the conversation is automatically identified by
// matching incoming data against recorded chunks. Once identified, subsequent
// data is verified chunk-by-chunk against the recording.
//
// [ConversationReplay.IsOver] reports whether all flows in the conversation
// have been replayed. The caller must call [ConversationReplay.Close] to
// release resources when done.
//
// [ConversationReplay.Close] is called automatically when the end of
// conversation is detected during reading/writing. If the conversation does
// not reach the end, it must be closed explicitly.
//
// [ConversationReplay] is not safe for concurrent use.
type ConversationReplay struct {
	mutex                sync.Mutex
	session              *ReplaySession
	conversationReplayID int64
	clientRole           string
	serverRole           string
	chunkCh              chan database.Chunk
	sendMatcher          *SendFlowMatcher
	sendBuf              *bytes.Buffer
	recvBuf              *bytes.Buffer
	nextChunk            *database.Chunk
	chunkSize            int
	logger               *slog.Logger
	started              bool

	// Flag that is used to help determine the direction after
	// [ConversationReplay.BeginRecv] was called but no chunks were read from
	// the channel yet.
	awaitingRecv bool 
}

func newConversationReplay(
	session *ReplaySession,
	conversationReplayID int64,
	clientRole string,
	serverRole string,
) *ConversationReplay {
	return &ConversationReplay{
		session:              session,
		conversationReplayID: conversationReplayID,
		clientRole:           clientRole,
		serverRole:           serverRole,
		sendBuf:              bytes.NewBuffer(make([]byte, 0)),
		recvBuf:              bytes.NewBuffer(make([]byte, 0)),
		chunkSize:            session.ChunkSize(),
		logger:               session.logger.With("conversationReplayID", conversationReplayID),
	}
}

// Get current conversation replay's direction.
func (r *ConversationReplay) Direction() ConversationReplayDirection {
	r.mutex.Lock()
	defer r.mutex.Unlock()

	return r.directionUnsafe()
}

func (r *ConversationReplay) directionUnsafe() ConversationReplayDirection {
	if !r.started {
		return ConversationReplayDirectionEither
	}

	if r.sendMatcher != nil || r.sendBuf.Len() > 0 || (r.nextChunk != nil && r.nextChunk.Sender == r.clientRole) {
		return ConversationReplayDirectionSend
	}

	if r.recvBuf.Len() > 0 || (r.nextChunk != nil && r.nextChunk.Sender == r.serverRole) {
		return ConversationReplayDirectionRecv
	}

	if r.awaitingRecv {
		// [ConversationReplay.BeginRecv] was called but no reading was done yet
		return ConversationReplayDirectionRecv
	}

	return ConversationReplayDirectionNone
}

// Prepares the conversation for a matching a send-flow. It creates a
// [SendFlowMatcher] that will match incoming data against recorded chunks
// to identify the conversation.
//
// Must be called before the first [ConversationReplay.Write].
//
// May return a database error if a read transaction cannot be started.
func (r *ConversationReplay) BeginSend() error {
	r.mutex.Lock()
	defer r.mutex.Unlock()

	r.started = true

	matcher, err := r.session.makeSendFlowMatcher(r.clientRole, r.serverRole)
	if err != nil {
		return err
	}

	r.sendMatcher = matcher

	r.logger.Debug(
		"Matching conversation by initial send-flow",
		"clientRole", r.clientRole,
		"serverRole", r.serverRole,
	)

	return nil
}

// Prepares the conversation for a receive-flow. It queries the
// database for a receive-flow matching the (server, client) role pair
// and blocks until the first chunk is available for reading.
//
// Must be called before the first [ConversationReplay.Read].
//
// Possible errors:
//   - [ErrNoMatchingFlow] if there are no receive-flows available to replay
//     for the given role pair. Whether or not this is a replay failure is up
//     for interpretation by the client. This error can be used as a sentinel
//     value to detect end of data gracefully (nothing more to receive).
//   - [ErrStall] if the session has stalled while waiting for chunks.
//
// May also return database or context errors.
func (r *ConversationReplay) BeginRecv() error {
	// Automatically close the [ConversationReplay] instance if we detect it's over
	defer r.autoClose()
	
	r.mutex.Lock()
	defer r.mutex.Unlock()

	r.logger.Debug(
		"Matching conversation by initial receive-flow",
		"clientRole", r.clientRole,
		"serverRole", r.serverRole,
	)

	r.started = true

	for r.chunkCh == nil {
		chunk, err := r.session.matchRecvFlow(r.serverRole, r.clientRole)
		if err != nil {
			return err
		}

		r.chunkCh = r.session.ClaimConversation(chunk)

		if r.chunkCh == nil {
			r.logger.Debug(
				"Retrying receive-flow match due to conflict (conversation already claimed)",
				"SequenceNumber", chunk.SequenceNumber,
				"ConversationID", chunk.ConversationID,
				"FlowID", chunk.FlowID,
				"ChunkNumber", chunk.ChunkNumber,
				"Sender", chunk.Sender,
				"Receiver", chunk.Receiver,
				"clientRole", r.clientRole,
				"serverRole", r.serverRole,
			)
		}
	}

	r.awaitingRecv = true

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

	r.mutex.Lock()
	defer r.mutex.Unlock()

	offset := 0
	for {
		n, err := r.recvBuf.Read(buf[offset:])
		offset += n
		if err != io.EOF {
			return offset, err
		} else if !r.awaitingRecv && (r.nextChunk == nil || r.nextChunk.Sender != r.serverRole) {
			return offset, io.EOF
		}

		if offset >= len(buf) {
			return offset, nil
		}

		r.recvBuf.Reset()

		if err := r.advanceChunk(); err != nil {
			return offset, err
		}

		if r.nextChunk == nil || r.nextChunk.Sender != r.serverRole {
			return offset, io.EOF
		}
	}
}

// Write handles incoming send-flow data. It serves two phases:
//
//  1. Conversation identification — until the conversation is identified
//     (only on the first send-flow), Write hashes the data and queries
//     the database to find a matching recorded flow.
//  2. Data verification — once identified, Write buffers the remaining data
//     and verifies it chunk-by-chunk against the recorded flow.
//
// The number of bytes consumed from buf is returned as n. Callers must
// always check n, even when an error is returned, as partial progress
// may have been made.
//
// Errors are grouped by phase:
//
// Phase 1 (identification):
//   - [ErrNoMatchingFlow] — the data does not match any recorded flow.
//   - [ErrFlowMismatch] — the conversation's direction is inconsistent
//     (e.g., Write called during a receive-flow).
//
// Phase 2 (verification):
//   - [ErrFlowMismatch] — buffered data does not match the recorded chunk.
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

	// An extra guard just to be sure nothing weird happens when buf is empty
	if len(buf) == 0 {
		return 0, nil
	}

	r.mutex.Lock()
	defer r.mutex.Unlock()

	offset := 0

	if r.nextChunk == nil {
		if r.directionUnsafe()&ConversationReplayDirectionSend != ConversationReplayDirectionSend {
			return 0, ErrFlowMismatch
		}

		for {
			// We have to identify the conversation based on sent data chunks first.
			n, err := r.sendMatcher.Write(buf)
			offset += n
			buf = buf[n:]

			if err != nil || r.sendMatcher.MatchingChunk() == nil {
				return offset, err
			}

			r.chunkCh = r.session.ClaimConversation(r.sendMatcher.MatchingChunk())

			if r.chunkCh == nil {
				r.logger.Debug(
					"Retrying send-flow match due to conflict (conversation already claimed)",
					"SequenceNumber", r.sendMatcher.MatchingChunk().SequenceNumber,
					"ConversationID", r.sendMatcher.MatchingChunk().ConversationID,
					"FlowID", r.sendMatcher.MatchingChunk().FlowID,
					"ChunkNumber", r.sendMatcher.MatchingChunk().ChunkNumber,
					"Sender", r.sendMatcher.MatchingChunk().Sender,
					"Receiver", r.sendMatcher.MatchingChunk().Receiver,
					"clientRole", r.clientRole,
					"serverRole", r.serverRole,
				)
				r.sendMatcher.SetMinConversationID(r.sendMatcher.MatchingChunk().ConversationID + 1)
				r.sendMatcher.ResetMatch()

				err = r.sendMatcher.Match(false)
				if err != nil && !errors.Is(err, ErrAmbiguousFlow) {
					return offset, err
				}
			} else {
				break
			}
		}

		r.logger.Debug(
			"Send-flow successfully matched",
			"SequenceNumber", r.sendMatcher.MatchingChunk().SequenceNumber,
			"ConversationID", r.sendMatcher.MatchingChunk().ConversationID,
			"FlowID", r.sendMatcher.MatchingChunk().FlowID,
			"ChunkNumber", r.sendMatcher.MatchingChunk().ChunkNumber,
			"Sender", r.sendMatcher.MatchingChunk().Sender,
			"Receiver", r.sendMatcher.MatchingChunk().Receiver,
			"clientRole", r.clientRole,
			"serverRole", r.serverRole,
		)

		if err := r.skipToMatchingChunk(); err != nil {
			return offset, err
		}

		r.sendMatcher = nil
	} else if r.directionUnsafe() != ConversationReplayDirectionSend {
		return 0, ErrFlowMismatch
	}

	n, err := r.sendBuf.Write(buf)
	offset += n
	if err != nil {
		return offset, err
	}

	err = r.checkSentChunks(false)
	if err != nil {
		return offset, err
	}

	return offset, nil
}

func (r *ConversationReplay) skipToMatchingChunk() error {
	for {
		if err := r.advanceChunk(); err != nil {
			return err
		}

		if r.nextChunk == nil {
			break
		}

		if r.nextChunk.SequenceNumber > r.sendMatcher.MatchingChunk().SequenceNumber {
			break
		}
	}

	return nil
}

// Signals the end of the current send-flow. It flushes any
// remaining buffered data and verifies it against the recorded flow.
//
// If the conversation has not yet been identified (no prior successful
// [ConversationReplay.Write] identified a match), FinalizeWrite first
// attempts to match the accumulated data.
//
// Must be called after the last [ConversationReplay.Write] for the current
// send-flow.
//
// Returns:
//   - [ErrNoMatchingFlow] — accumulated data does not match any recorded flow.
//   - [ErrFlowMismatch] — buffered data does not match the recorded flow,
//     or the conversation's direction is inconsistent.
//   - [ErrStall] — the session stalled while advancing chunks.
//
// Database and context errors may also be returned.
func (r *ConversationReplay) FinalizeWrite() error {
	// Automatically close the [ConversationReplay] instance if we detect it's over
	defer r.autoClose()

	r.mutex.Lock()
	defer r.mutex.Unlock()

	if r.nextChunk == nil {
		if r.directionUnsafe()&ConversationReplayDirectionSend != ConversationReplayDirectionSend {
			return ErrFlowMismatch
		}

		for {
			if err := r.sendMatcher.Match(true); err != nil {
				return err
			}

			r.chunkCh = r.session.ClaimConversation(r.sendMatcher.MatchingChunk())

			if r.chunkCh == nil {
				r.logger.Debug(
					"Retrying send-flow match due to conflict (conversation already claimed)",
					"SequenceNumber", r.sendMatcher.MatchingChunk().SequenceNumber,
					"ConversationID", r.sendMatcher.MatchingChunk().ConversationID,
					"FlowID", r.sendMatcher.MatchingChunk().FlowID,
					"ChunkNumber", r.sendMatcher.MatchingChunk().ChunkNumber,
					"Sender", r.sendMatcher.MatchingChunk().Sender,
					"Receiver", r.sendMatcher.MatchingChunk().Receiver,
					"clientRole", r.clientRole,
					"serverRole", r.serverRole,
				)

				r.sendMatcher.SetMinConversationID(r.sendMatcher.MatchingChunk().ConversationID + 1)
				r.sendMatcher.ResetMatch()
			} else {
				break
			}
		}

		r.logger.Debug(
			"Send-flow successfully matched",
			"SequenceNumber", r.sendMatcher.MatchingChunk().SequenceNumber,
			"ConversationID", r.sendMatcher.MatchingChunk().ConversationID,
			"FlowID", r.sendMatcher.MatchingChunk().FlowID,
			"ChunkNumber", r.sendMatcher.MatchingChunk().ChunkNumber,
			"Sender", r.sendMatcher.MatchingChunk().Sender,
			"Receiver", r.sendMatcher.MatchingChunk().Receiver,
			"clientRole", r.clientRole,
			"serverRole", r.serverRole,
		)

		if err := r.skipToMatchingChunk(); err != nil {
			return err
		}

		r.sendMatcher = nil
	} else if r.directionUnsafe() != ConversationReplayDirectionSend {
		return ErrFlowMismatch
	}

	return r.checkSentChunks(true)
}

// Get ID of the conversation replay. This is a separate ID completely unrelated
// to [ConversationReplay.ConversationID].
func (r *ConversationReplay) ConversationReplayID() int64 {
	return r.conversationReplayID
}

// Get ID of the replayed conversation. If no conversation has been matched yet,
// will return 0.
func (r *ConversationReplay) ConversationID() int64 {
	r.mutex.Lock()
	defer r.mutex.Unlock()

	if r.nextChunk == nil {
		return 0
	}

	return r.nextChunk.ConversationID
}

// Check if the conversation is over.
func (r *ConversationReplay) IsOver() bool {
	r.mutex.Lock()
	defer r.mutex.Unlock()

	return r.isOverUnsafe()
}

func (r *ConversationReplay) isOverUnsafe() bool {
	return r.directionUnsafe() == ConversationReplayDirectionNone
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

	r.mutex.Lock()
	defer r.mutex.Unlock()

	r.sendMatcher = nil

	return nil
}

func (r *ConversationReplay) autoClose() {
	if r.IsOver() {
		r.logger.Debug("autoClose() triggered")
		_ = r.Close()
	}
}

func (r *ConversationReplay) checkSentChunks(finalize bool) error {
	for r.sendBuf.Len() >= r.chunkSize || finalize {
		// We want to get the next chunk from the database and then see if it
		// matches what we have in the buffer.
		// If it doesn't, the function will fail with ErrFlowMismatch
		if r.nextChunk == nil || r.nextChunk.Sender != r.clientRole {
			// No more chunks are expected
			if r.sendBuf.Len() != 0 {
				return ErrFlowMismatch
			}

			break
		}

		bufferedChunk := r.sendBuf.Next(r.chunkSize)

		if !bytes.Equal(bufferedChunk, r.nextChunk.Data) {
			return ErrFlowMismatch
		}

		if len(bufferedChunk) <= r.chunkSize && r.sendBuf.Len() == 0 && finalize {
			// This looks like the final chunk in the flow

			if !r.nextChunk.Final {
				return ErrFlowMismatch
			}

			if err := r.advanceChunk(); err != nil {
				return err
			}

			break
		}

		// Get the next chunk. We are always one chunk ahead of the input
		if err := r.advanceChunk(); err != nil {
			return err
		}
	}

	// Shrink the buffer
	r.sendBuf = bytes.NewBuffer(bytes.Clone(r.sendBuf.Bytes()))

	return nil
}

func (r *ConversationReplay) advanceChunk() error {
	r.awaitingRecv = false

	r.session.stallDeadline.Stall()
	defer r.session.stallDeadline.Unstall()

	chunk, ok := <-r.chunkCh

	if !ok {
		err := context.Cause(r.session.Context())
		if err != nil && err != context.Canceled {
			return err
		}

		r.nextChunk = nil
	} else {
		r.nextChunk = &chunk

		if chunk.Receiver == r.clientRole {
			if _, err := r.recvBuf.Write(r.nextChunk.Data); err != nil {
				return err
			}
		}
	}

	return nil
}
