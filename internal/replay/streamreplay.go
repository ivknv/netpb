package replay

import (
	"bytes"
	"context"
	"log/slog"
	"sync"
	"sync/atomic"

	"github.com/ivknv/netpb/internal/common"
	"github.com/ivknv/netpb/pkg/database"
	"github.com/ivknv/netpb/pkg/types"
)

type StreamReplayDirection int32

const (
	// Neither [StreamReplay.Read] nor [StreamReplay.Write] are expected
	StreamReplayDirectionNone StreamReplayDirection = 0

	// [StreamReplay.Read] is expected
	StreamReplayDirectionRecv StreamReplayDirection = 1

	// [StreamReplay.Write] is expected
	StreamReplayDirectionSend StreamReplayDirection = 2

	// Either [StreamReplay.Read] or [StreamReplay.Write] are expected
	StreamReplayDirectionEither StreamReplayDirection = StreamReplayDirectionSend | StreamReplayDirectionRecv
)

// [StreamReplay] manages the replay of a single bidirectional stream.
// It behaves a lot like [io.ReadWriter].
//
// A stream alternates between outgoing messages (client to server) and
// incoming messages (server to client). Callers begin each message with either
// [StreamReplay.BeginSend] or [StreamReplay.BeginRecv], then use
// [StreamReplay.Write] and [StreamReplay.Read] to exchange data.
// [StreamReplay.EndMessage] terminates the current message.
//
// On the first outgoing message, the stream is automatically identified by
// matching incoming data against recorded chunks. Once identified, subsequent
// data is verified chunk-by-chunk against the recording.
//
// [StreamReplay.IsOver] reports whether all messages in the stream
// have been replayed. The caller must call [StreamReplay.Close] to
// release resources when done.
//
// [StreamReplay.Close] is called automatically when the end of
// stream is detected during reading/writing. If the stream does
// not reach the end, it must be closed explicitly.
//
// Concurrent use of [StreamReplay] does not make sense but is safe.
type StreamReplay struct {
	router     *streamRouter
	dispatcher *replayDispatcher
	queries    *replayQueries

	streamReplayID types.StreamReplayID
	agentRole      types.AgentRole
	serverRole     types.ServerRole
	chunkSize      int
	logger         *slog.Logger
	currentChunk   atomic.Pointer[database.Chunk]
	lastChunk      *database.Chunk
	direction      atomic.Int32

	mutex sync.Mutex

	sendSide streamReplaySendSide
	recvSide streamReplayRecvSide

	hasher *common.ChunkHasher
}

func newStreamReplay(
	session *ReplaySession,
	streamReplayID types.StreamReplayID,
	agentRole types.AgentRole,
	serverRole types.ServerRole,
) *StreamReplay {
	logger := session.logger.With("streamReplayID", streamReplayID)

	hasher := common.NewChunkHasher()

	streamReplay := StreamReplay{
		router:         session.router,
		dispatcher:     session.dispatcher,
		queries:        session.queries,
		streamReplayID: streamReplayID,
		agentRole:      agentRole,
		serverRole:     serverRole,
		chunkSize:      session.ChunkSize(),
		logger:         logger,
		hasher:         hasher,

		sendSide: streamReplaySendSide{
			logger:     logger.With("side", "send"),
			router:     session.router,
			dispatcher: session.dispatcher,
			queries:    session.queries,
		},
		recvSide: streamReplayRecvSide{
			buf:        bytes.NewBuffer(make([]byte, 0)),
			logger:     logger.With("side", "recv"),
			router:     session.router,
			dispatcher: session.dispatcher,
			queries:    session.queries,
		},
	}

	streamReplay.direction.Store(int32(StreamReplayDirectionEither))

	streamReplay.sendSide.accumulator = common.NewChunkAccumulator(
		streamReplay.chunkSize,
		streamReplay.sendSide.onChunkAccumulated,
	)
	streamReplay.sendSide.streamReplay = &streamReplay
	streamReplay.recvSide.streamReplay = &streamReplay

	return &streamReplay
}

// Get current stream replay's direction.
func (r *StreamReplay) Direction() StreamReplayDirection {
	return StreamReplayDirection(r.direction.Load())
}

// Get current message length. If there is no current message, returns 0, nil.
func (r *StreamReplay) GetCurrentMessageLength() (int64, error) {
	chunk := r.currentChunk.Load()
	if chunk == nil {
		return 0, nil
	}

	return r.queries.GetMessageLength(chunk.MsgID)
}

// Prepares the stream for a matching an outgoing message. It creates a
// [StreamContentMatcher] that will match incoming data against recorded chunks
// to identify the stream.
//
// Must be called before the first [StreamReplay.Write].
//
// May return a database error if a read transaction cannot be started.
func (r *StreamReplay) BeginSend() error {
	r.mutex.Lock()
	defer r.mutex.Unlock()

	r.direction.Store(int32(StreamReplayDirectionSend))

	return r.sendSide.Begin()
}

// Prepares the stream for an incoming message. It queries the
// database for an incoming message matching the (server, agent) role pair.
//
// Must be called before the first [StreamReplay.Read].
//
// Possible errors:
//   - [ErrNoMatchingStream] if there are no incoming messages available to replay
//     for the given role pair. Whether or not this is a replay failure is up
//     for interpretation by the client. This error can be used as a sentinel
//     value to detect end of data gracefully (nothing more to receive).
//
// May also return database or context errors.
func (r *StreamReplay) BeginRecv() error {
	// Automatically close the [StreamReplay] instance if we detect it's over
	defer r.autoClose()

	r.mutex.Lock()
	defer r.mutex.Unlock()

	r.direction.Store(int32(StreamReplayDirectionRecv))

	return r.recvSide.Begin()
}

// Prepares the stream for either send- or incoming message. It queries the
// database for a message matching the (server, agent) role pair.
//
// Possible errors:
//   - [ErrNoMatchingStream] if there are no messages available to replay for the
//     given role pair. Whether or not this is a replay failure is up for
//     interpretation by the client. This error can be used as a sentinel value
//     to detect end of data gracefully (nothing more to receive).
//
// May also return database or context errors.
func (r *StreamReplay) BeginAny() error {
	// Automatically close the [StreamReplay] instance if we detect it's over
	defer r.autoClose()

	r.mutex.Lock()
	defer r.mutex.Unlock()

	r.logger.Debug(
		"Matching stream by initial roles",
		"agentRole", r.agentRole,
		"serverRole", r.serverRole,
	)

	sig := database.PeerSignature{
		Peer2: types.PeerName(r.serverRole),
		Peer1: types.PeerName(r.agentRole),
	}

	for {
		chunk, err := r.queries.MatchByPeerNames(sig)
		if err != nil {
			return err
		}

		claimErr := r.router.ClaimStream(r.streamReplayID, sig, chunk)
		if claimErr != nil {
			r.logger.Debug(
				"Retrying match based on peer names due to conflict (stream already claimed)",
				"SequenceNumber", chunk.SequenceNumber,
				"StreamID", chunk.StreamID,
				"MsgID", chunk.MsgID,
				"ChunkNumber", chunk.ChunkNumber,
				"Sender", chunk.Sender,
				"Receiver", chunk.Receiver,
				"agentRole", r.agentRole,
				"serverRole", r.serverRole,
			)

			if claimErr == errClaimConflict {
				sig.MinStreamID = chunk.StreamID + 1
			}
		} else {
			if chunk.Sender == types.Sender(r.agentRole) {
				if err := r.sendSide.skipToMatchingChunk(chunk.MsgNumber, chunk.ChunkNumber); err != nil {
					return err
				}
			} else {
				r.direction.Store(int32(StreamReplayDirectionRecv))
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
// Possible errors:
//   - [ErrStreamMismatch] on unexpected stream direction;
//   - [ErrStall] if the session stalls while waiting for a chunk.
//   - May also return context errors from the session.
func (r *StreamReplay) Read(buf []byte) (int, error) {
	// Automatically close the [StreamReplay] instance if we detect it's over
	defer r.autoClose()

	r.mutex.Lock()
	defer r.mutex.Unlock()

	return r.recvSide.Read(buf)
}

// Write handles incoming outgoing message data. It serves two phases:
//
//  1. Stream identification — until the stream is identified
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
//   - [ErrNoMatchingStream] — the data does not match any recorded message.
//   - [ErrStreamMismatch] — the stream's direction is inconsistent
//     (e.g., Write called during an incoming message).
//
// Phase 2 (verification):
//   - [ErrStreamMismatch] — buffered data does not match the recorded chunk.
//   - [ErrStall] — the session stalled while advancing to the next chunk.
//
// All of these errors are terminal: the stream must be abandoned and the
// session should be cancelled. Phase 2 errors indicate the application under
// test produced unexpected output.
//
// Database and context errors may also be returned at any point.
func (r *StreamReplay) Write(buf []byte) (int, error) {
	// Automatically close the [StreamReplay] instance if we detect it's over
	defer r.autoClose()

	r.mutex.Lock()
	defer r.mutex.Unlock()

	return r.sendSide.Write(buf)
}

// Signals that the incoming message has been fully consumed.
//
// Must be called after the last [StreamReplay.Read] for the current message.
//
// Returns:
//   - [ErrStreamMismatch] — buffered data does not match the recorded message,
func (r *StreamReplay) FinalizeRead() error {
	// Automatically close the [StreamReplay] instance if we detect it's over
	defer r.autoClose()

	r.mutex.Lock()
	defer r.mutex.Unlock()

	return r.recvSide.FinalizeRead()
}

// Signals the end of the current outgoing message. It flushes any remaining
// buffered data and verifies it against the recorded message.
//
// Must be called after the last [StreamReplay.Write] for the current
// message.
//
// Returns:
//   - [ErrNoMatchingStream] — accumulated data does not match any recorded message.
//   - [ErrStreamMismatch] — buffered data does not match the recorded message,
//     or the stream's direction is inconsistent.
//   - [ErrStall] — the session stalled while advancing chunks.
//
// Database and context errors may also be returned.
func (r *StreamReplay) FinalizeWrite() error {
	// Automatically close the [StreamReplay] instance if we detect it's over
	defer r.autoClose()

	r.mutex.Lock()
	defer r.mutex.Unlock()

	return r.sendSide.FinalizeWrite()
}

// Get ID of the stream replay. This is a separate ID completely unrelated
// to [StreamReplay.StreamID].
func (r *StreamReplay) StreamReplayID() types.StreamReplayID {
	return r.streamReplayID
}

// Check if the stream is over.
func (r *StreamReplay) IsOver() bool {
	return r.Direction() == StreamReplayDirectionNone
}

// Get the server's role in this stream replay.
func (r *StreamReplay) ServerRole() types.ServerRole {
	return r.serverRole
}

// Get the client's role in this stream replay.
func (r *StreamReplay) AgentRole() types.AgentRole {
	return r.agentRole
}

// Close the stream replay. It should not be used in any way afterwards.
func (r *StreamReplay) Close() error {
	defer r.router.DeleteStreamReplay(r.streamReplayID)

	r.logger.Debug("Closing StreamReplay")

	return nil
}

func (r *StreamReplay) autoClose() {
	if r.IsOver() {
		r.logger.Debug("autoClose() triggered")
		_ = r.Close()
	}
}

func (r *StreamReplay) requestNextChunk() (*database.Chunk, error) {
	r.logger.Debug("Next chunk requested")

	r.dispatcher.StallDeadline().Stall()
	defer r.dispatcher.StallDeadline().Unstall()

	if err := r.ackCurrentChunk(); err != nil {
		return nil, err
	}

	if r.lastChunk != nil && r.lastChunk.EndOfStream {
		r.acceptChunk(nil)
		return nil, nil
	}

	for {
		chunk, err := r.router.RecvChunk(r.streamReplayID)
		if err != nil {
			return nil, err
		}

		// Reject chunks if they were already processed in the past
		if chunk != nil && r.lastChunk != nil {
			if chunk.MsgNumber < r.lastChunk.MsgNumber {
				continue
			}

			if chunk.MsgNumber == r.lastChunk.MsgNumber && chunk.ChunkNumber <= r.lastChunk.ChunkNumber {
				continue
			}
		}

		r.acceptChunk(chunk)
		return chunk, nil
	}
}

func (r *StreamReplay) ackCurrentChunk() error {
	if err := r.sendSide.AckChunk(); err != nil {
		return err
	}

	if err := r.recvSide.AckChunk(); err != nil {
		return err
	}

	if chunk := r.currentChunk.Load(); chunk != nil {
		r.currentChunk.Store(nil)
		r.direction.Store(int32(StreamReplayDirectionEither))
	}

	return nil
}

func (r *StreamReplay) acceptChunk(chunk *database.Chunk) {
	if chunk == nil {
		r.direction.Store(int32(StreamReplayDirectionNone))
	} else if chunk.Sender == types.Sender(r.agentRole) {
		r.direction.Store(int32(StreamReplayDirectionSend))
	} else {
		r.direction.Store(int32(StreamReplayDirectionRecv))
	}

	if chunk != nil {
		r.lastChunk = chunk
	}

	r.currentChunk.Store(chunk)
	r.sendSide.AcceptChunk(chunk)
	r.recvSide.AcceptChunk(chunk)
}

func (r *StreamReplay) catchUpToChunk(sequenceNumber types.SequenceNumber) error {
	r.logger.Debug("Skipping to matching chunk", "sequenceNumber", sequenceNumber)

	r.dispatcher.StallDeadline().Stall()
	defer r.dispatcher.StallDeadline().Unstall()

	for {
		if err := r.ackCurrentChunk(); err != nil {
			return err
		}

		chunk, err := r.router.RecvChunk(r.streamReplayID)
		if err != nil {
			return err
		}

		r.acceptChunk(chunk)

		if chunk == nil || chunk.SequenceNumber >= sequenceNumber {
			break
		}
	}

	return nil
}

type streamSwitchMatchFunc func(minSequenceNumber types.SequenceNumber) (*database.Chunk, error)

func (r *StreamReplay) switchStream(matchFunc streamSwitchMatchFunc) error {
	r.logger.Debug("Switching streams")

	var minSequenceNumber types.SequenceNumber

	for {
		chunk, err := matchFunc(minSequenceNumber)
		if err != nil {
			return err
		} else if chunk == nil {
			return ErrStreamMismatch
		}

		err = r.router.RerouteStream(r.streamReplayID, chunk)
		if err != nil {
			minSequenceNumber = chunk.SequenceNumber + 1
			continue
		}

		r.logger.Debug(
			"Stream switching succeeded",
			"StreamID", chunk.StreamID,
			"SequenceNumber", chunk.SequenceNumber,
		)

		if r.lastChunk != nil {
			r.logger.Debug(
				"Replaying the previous stream",
				"StreamID",
				r.lastChunk.StreamID,
				"SequenceNumber",
				r.lastChunk.SequenceNumber,
			)

			err := func() error {
				ctx, cancel := context.WithCancel(r.router.ctx)
				defer cancel()

				chunks, err := r.queries.GetStreamChunks(ctx, r.lastChunk.StreamID)
				if err != nil {
					return err
				}

				for chunkOrError := range chunks {
					if chunkOrError.Err != nil {
						return chunkOrError.Err
					}

					if chunkOrError.Chunk.SequenceNumber <= r.lastChunk.SequenceNumber {
						func() {
							r.dispatcher.StallDeadline().Stall()
							defer r.dispatcher.StallDeadline().Unstall()

							r.router.SendChunk(*chunkOrError.Chunk)
						}()
					} else {
						break
					}
				}

				return nil
			}()

			if err != nil {
				return err
			}
		}

		r.catchUpToChunk(chunk.SequenceNumber)
		break
	}

	return nil
}

func (r *StreamReplay) switchStreamByDirection(sender types.Sender, receiver types.Receiver) error {
	signature := database.DirectionWithHashSignature{
		HashSoFar: r.hasher.HexSum(),
		Sender:    sender,
		Receiver:  receiver,
	}

	// If we don't reset currentChunk for both sides to nil, otherwise it might
	// get ACKed later during stream switching
	r.sendSide.currentChunk = nil
	r.recvSide.currentChunk = nil

	return r.switchStream(func(minSequenceNumber types.SequenceNumber) (*database.Chunk, error) {
		signature.MinSequenceNumber = minSequenceNumber
		return r.queries.MatchByDirectionWithHash(signature)
	})
}

func (r *StreamReplay) switchStreamByContent() error {
	signature := database.ContentSignature{HashSoFar: r.hasher.HexSum()}

	// If we don't reset currentChunk for both sides to nil, otherwise it might
	// get ACKed later during stream switching
	r.sendSide.currentChunk = nil
	r.recvSide.currentChunk = nil

	return r.switchStream(func(minSequenceNumber types.SequenceNumber) (*database.Chunk, error) {
		signature.MinSequenceNumber = minSequenceNumber
		return r.queries.MatchStreamByContent(signature)
	})
}
