package replay

import (
	"context"
	"fmt"
	"log/slog"
	"runtime/debug"
	"sync"
	"sync/atomic"
	"time"

	"github.com/ivknv/netpb/pkg/database"
)

// [ReplaySession] manages the replay of a previously recorded session. It
// opens a database and dispatches chunks to individual streams in
// recorded sequence order.
//
// Use [OpenReplaySession] to create a session from a database file, then
// [ReplaySession.BeginStream] to create replay streams. Each
// stream independently replays its send and receive messages.
//
// Chunk dispatch runs in a background goroutine that reads chunks from the
// database sequentially and feeds them into per-stream channels. A
// stream blocks on its channel until its turn in the recorded
// sequence, which provides reordering tolerance.
//
// If any stream encounters a terminal error, the session is cancelled
// and all subsequent streams fail. Use [ReplaySession.Cancel] to
// abort a session early, and [ReplaySession.Close] to release resources
// after completion.
//
// A [StallDeadline] monitors for deadlocks: if the configured
// [ReplaySessionConfig.StallTimeout] elapses with no chunk dispatch
// progress, the session is cancelled with [ErrStall].
//
// [ReplaySession] is safe for concurrent use.
type ReplaySession struct {
	ctx            context.Context
	cancel         context.CancelCauseFunc
	chunkdb        *database.ChunkDatabase
	tx             *database.ChunkDatabaseTx
	mutex          sync.Mutex
	sequenceNumber int64
	wg             sync.WaitGroup
	done           bool
	streams        map[int64]*streamReplayChunkSource
	stallDeadline  *StallDeadline
	logger         *slog.Logger

	// Channel used for confirming that the dispatched chunks have been fully
	// processed
	ackCh chan int64

	lastClaimedStreams streamReplayCache

	lastStreamReplayID atomic.Int64
	streamReplays      map[int64]*StreamReplay
}

// Configuration for [ReplaySession].
type ReplaySessionConfig struct {
	// StallTimeout is the maximum duration the session may spend without
	// dispatching a chunk before it is cancelled with [ErrStall].
	// A zero value disables stall detection.
	StallTimeout time.Duration

	// Logger that will be used by the replay session.
	Logger *slog.Logger
}

// Opens a recorded chunk database and starts a replay session. dbPath must be
// a valid SQLite URI (e.g., "file:/path/to/db?mode=ro").
//
// The session begins dispatching chunks in a background goroutine immediately.
// Streams created via [ReplaySession.BeginStream] block on their
// per-stream channel until the dispatcher reaches their position in the
// recorded sequence.
//
// The session is tied to parentCtx: if parentCtx is cancelled, the session is
// implicitly cancelled. Use [ReplaySession.Close] to release resources.
//
// If the database cannot be opened, returns [database.ErrCannotOpen], otherwise
// if there was a different error, returns that error unchanged.
func OpenReplaySession(
	parentCtx context.Context,
	dbPath string,
	config ReplaySessionConfig,
) (*ReplaySession, error) {
	ctx, cancel := context.WithCancelCause(parentCtx)

	config.Logger.Info("Opening replay session", "dbPath", dbPath)

	db, err := database.OpenChunkDatabase(ctx, dbPath, 0, false)
	if err != nil {
		config.Logger.Error("OpenChunkDatabase", "dbPath", dbPath, "err", err)

		cancel(err)
		return nil, err
	}

	tx, err := db.Begin()
	if err != nil {
		config.Logger.Error("OpenChunkDatabase.Begin", "dbPath", dbPath, "err", err)

		_ = db.Close()
		cancel(err)
		return nil, err
	}

	config.Logger.Info("Opened replay session", "dbPath", dbPath, "chunkSize", db.ChunkSize)

	session := ReplaySession{
		ctx:                ctx,
		cancel:             cancel,
		chunkdb:            db,
		tx:                 tx,
		streams:            make(map[int64]*streamReplayChunkSource),
		stallDeadline:      NewStallDeadline(config.StallTimeout, func() { cancel(ErrStall) }),
		logger:             config.Logger,
		ackCh:              make(chan int64),
		lastClaimedStreams: newStreamClaimCache(),
		streamReplays:      make(map[int64]*StreamReplay),
	}

	session.wg.Go(session.dispatchLoop)

	return &session, nil
}

// Replay session's context.
func (s *ReplaySession) Context() context.Context {
	return s.ctx
}

// Cancel replay session's context with cause.
func (s *ReplaySession) Cancel(cause error) {
	s.cancel(cause)
}

// Claim a chunk channel for a stream associated with the passed chunk. Each
// stream's channel can be claimed only once. If successful, returns the
// chunk channel. If the channel has already been claimed, returns nil.
//
// The signature is used for keeping track of the last claimed stream ID
// per signature. This is used for reducing the number of database queries due
// to claim loop retries in [StreamReplay]. It must be one of
// [database.OutgoingMessageSignature], [database.IncomingMessageSignature], or
// [database.AnyMessageSignature].
func (s *ReplaySession) ClaimStream(signature any, chunk *database.Chunk) chan database.Chunk {
	s.mutex.Lock()
	defer s.mutex.Unlock()

	stream := s.getStream(chunk.StreamID)

	s.logger.Debug(
		"Attempting to claim stream",
		"streamID", chunk.StreamID,
		"sender", chunk.Sender,
		"receiver", chunk.Receiver,
		"label", chunk.Label,
	)

	if stream.IsInUse() {
		s.logger.Debug(
			"Stream is already claimed",
			"streamID", chunk.StreamID,
			"sender", chunk.Sender,
			"receiver", chunk.Receiver,
			"label", chunk.Label,
		)
		return nil
	}

	s.logger.Debug(
		"Successfully claimed stream",
		"streamID", chunk.StreamID,
		"sender", chunk.Sender,
		"receiver", chunk.Receiver,
		"label", chunk.Label,
	)

	stream.SetInUse()

	lastClaimedID := s.lastClaimedStreams.GetLastClaimedID(signature)
	s.lastClaimedStreams.SetLastClaimedID(signature, max(lastClaimedID, chunk.StreamID))

	return stream.ChunkChannel()
}

// Close the replay session, release its associated resources. If the session
// is still running, the context will be canceled with nil cause first.
func (s *ReplaySession) Close() error {
	s.logger.Info("Closing replay session")

	s.cancel(nil)
	s.wg.Wait()

	s.cleanupStreamReplays()

	if s.tx != nil {
		err := s.tx.Rollback()
		if err != nil {
			if s.chunkdb != nil {
				_ = s.chunkdb.Close()
				s.chunkdb = nil
			}

			return err
		}
	}

	s.tx = nil

	if s.chunkdb != nil {
		err := s.chunkdb.Close()
		if err != nil {
			return err
		}

		s.chunkdb = nil
	}

	return nil
}

// Returns true if the replay session is done - all recorded chunks were fully
// replayed without any errors. Otherwise, returns false.
func (s *ReplaySession) IsDone() bool {
	s.mutex.Lock()
	defer s.mutex.Unlock()

	return s.done
}

// Creates a new [StreamReplay] instance for the given role pair. The
// stream begins in an idle state; call [StreamReplay.BeginSend] or
// [StreamReplay.BeginRecv] to start the first message.
//
// The clientRole and serverRole are opaque labels that must match the roles
// used during recording. They will be used for matching by sender and receiver
// columns in the database.
//
// Possible errors:
//   - [ErrNoMatchingMessage] when session is already done
//   - any other context error
//
// On success, returns a new [StreamReplay] instance.
func (s *ReplaySession) BeginStream(
	clientRole string,
	serverRole string,
	label string,
) (*StreamReplay, error) {
	streamReplayID := s.lastStreamReplayID.Add(1)
	s.logger.Debug(
		"Starting a new stream replay",
		"streamReplayID", streamReplayID,
		"clientRole", clientRole,
		"serverRole", serverRole,
		"label", label,
	)

	s.mutex.Lock()
	defer s.mutex.Unlock()

	if s.Context().Err() != nil {
		return nil, context.Cause(s.Context())
	}

	if s.done {
		return nil, fmt.Errorf("%w: session is already done", ErrNoMatchingMessage)
	}

	c := newStreamReplay(s, streamReplayID, clientRole, serverRole, label)
	s.streamReplays[streamReplayID] = c

	return c, nil
}

// Retrieve a [StreamReplay] instance that was previously created with
// [ReplaySession.BeginStream]. If there's no active instance with the
// specified ID, returns nil.
func (s *ReplaySession) GetStreamReplay(streamReplayID int64) *StreamReplay {
	s.mutex.Lock()
	defer s.mutex.Unlock()

	return s.streamReplays[streamReplayID]
}

// Get sequence number of the last chunk that was retrieved from the database.
// This value gets updated every time the dispatch loop progresses.
func (s *ReplaySession) SequenceNumber() int64 {
	s.mutex.Lock()
	defer s.mutex.Unlock()

	return s.sequenceNumber
}

// Get chunk size that is used within the replayed session.
func (s *ReplaySession) ChunkSize() int {
	return s.chunkdb.ChunkSize
}

// Get the stall timeout that is used within the replayed session.
func (s *ReplaySession) StallTimeout() time.Duration {
	return s.stallDeadline.Timeout()
}

func (s *ReplaySession) dispatchLoop() {
	// This is the heart of the whole replay session.
	// Here we distribute chunks in a strict order of the recorded session to
	// consumers using many channels.

	defer func() {
		if err := recover(); err != nil {
			s.logger.Error("Panic in the dispatch loop", "err", err, "stack", debug.Stack())
			s.cancel(fmt.Errorf("panic: %v\n%s", err, debug.Stack()))
		}

		if s.ctx.Err() != nil && context.Cause(s.ctx) != context.Canceled {
			s.logger.Error("Context error", "cause", context.Cause(s.ctx))
		}

		s.stallDeadline.Stop()
		s.cleanupStreams()
		s.cancel(nil)

		s.logger.Info("Dispatch loop exited")
	}()

	chunkCh := s.tx.GetAllChunks(s.ctx)

	for {
		select {
		case <-s.Context().Done():
			s.logger.Info("Dispatch loop: context canceled", "cause", context.Cause(s.Context()))
			return
		case chunkOrError, ok := <-chunkCh:
			if !ok {
				s.setDone()
				return
			} else if chunkOrError.Err != nil {
				s.cancel(chunkOrError.Err)
				return
			}

			s.logger.Debug(
				"Next chunk",
				"SequenceNumber", chunkOrError.Chunk.SequenceNumber,
				"StreamID", chunkOrError.Chunk.StreamID,
				"MsgID", chunkOrError.Chunk.MsgID,
				"ChunkNumber", chunkOrError.Chunk.ChunkNumber,
				"Sender", chunkOrError.Chunk.Sender,
				"Receiver", chunkOrError.Chunk.Receiver,
				"Label", chunkOrError.Chunk.Label,
			)

			var stream *streamReplayChunkSource

			func() {
				s.mutex.Lock()
				defer s.mutex.Unlock()

				s.sequenceNumber = chunkOrError.Chunk.SequenceNumber
				stream = s.getStream(chunkOrError.Chunk.StreamID)
			}()

			// We reset the stall deadline every time there's progress in
			// the replay session (every time there's chunk message). This
			// works for both send and receive directions, since they both
			// involve reading from the chunk channel.
			s.stallDeadline.Heartbeat()

			select {
			case stream.ChunkChannel() <- *chunkOrError.Chunk:
			case <-s.Context().Done():
				s.logger.Info("Dispatch loop: context canceled", "cause", context.Cause(s.Context()))
				return
			}

			s.logger.Debug("Waiting for ACK", "sequenceNumber", chunkOrError.Chunk.SequenceNumber)

			select {
			case ackSeqNum := <-s.ackCh:
				s.logger.Debug("ACK", "sequenceNumber", ackSeqNum)

				if ackSeqNum != chunkOrError.Chunk.SequenceNumber {
					s.cancel(
						fmt.Errorf(
							"replay dispatch loop: got ACK for the wrong sequence number (expected %d, got %d)",
							chunkOrError.Chunk.SequenceNumber,
							ackSeqNum,
						),
					)
					return
				}
			case <-s.Context().Done():
				s.logger.Info("Dispatch loop: context canceled", "cause", context.Cause(s.Context()))
				return
			}

			if chunkOrError.Chunk.EndOfStream {
				s.closeAndDeleteStream(chunkOrError.Chunk.StreamID)
			}
		}
	}
}

func (s *ReplaySession) getAckChannel() chan<- int64 {
	return s.ackCh
}

func (s *ReplaySession) getStream(streamID int64) *streamReplayChunkSource {
	stream, ok := s.streams[streamID]
	if !ok {
		stream = newStreamReplayChunkStream()
		s.streams[streamID] = stream
	}

	return stream
}

func (s *ReplaySession) closeAndDeleteStream(streamID int64) {
	s.mutex.Lock()
	defer s.mutex.Unlock()

	s.streams[streamID].Close()
	delete(s.streams, streamID)

	s.logger.Debug("Closed stream", "StreamID", streamID)
}

func (s *ReplaySession) cleanupStreams() {
	s.logger.Debug("Cleaning up streams")

	s.mutex.Lock()
	defer s.mutex.Unlock()

	for streamID, chunkStream := range s.streams {
		chunkStream.Close()
		delete(s.streams, streamID)
	}
}

func (s *ReplaySession) deleteStreamReplay(streamReplayID int64) {
	s.mutex.Lock()
	defer s.mutex.Unlock()

	delete(s.streamReplays, streamReplayID)
}

func (s *ReplaySession) cleanupStreamReplays() {
	s.logger.Debug("Cleaning up stream replays")

	for {
		streamReplays := make([]*StreamReplay, 0)

		func() {
			s.mutex.Lock()
			defer s.mutex.Unlock()

			for _, streamReplay := range s.streamReplays {
				streamReplays = append(streamReplays, streamReplay)
			}
		}()

		for _, streamReplay := range streamReplays {
			_ = streamReplay.Close()
		}

		if len(streamReplays) == 0 {
			break
		}
	}
}

func (s *ReplaySession) setDone() {
	s.mutex.Lock()
	defer s.mutex.Unlock()

	s.done = true
	s.logger.Info("Replay session is done")
}

func (s *ReplaySession) makeOutgoingMessageMatcher(sender string, receiver string, label string) *OutgoingMessageMatcher {
	return NewOutgoingMessageMatcher(
		sender,
		receiver,
		label,
		s.chunkdb.ChunkSize,
		s.matchOutgoingMsg,
	)
}

func (s *ReplaySession) matchIncomingMsg(sig database.IncomingMessageSignature) (*database.Chunk, error) {
	func() {
		s.mutex.Lock()
		defer s.mutex.Unlock()

		sig.MinSequenceNumber = s.sequenceNumber

		lastClaimedID := s.lastClaimedStreams.GetLastClaimedID(sig)
		sig.MinStreamID = max(sig.MinStreamID, lastClaimedID+1)

		if lastClaimedID > 0 && sig.MinStreamID == lastClaimedID+1 {
			s.logger.Debug("matchIncomingMsg(): used claim cache", "minStreamID", sig.MinStreamID)
		}
	}()

	tx, err := s.chunkdb.Begin()
	if err != nil {
		return nil, err
	}

	chunk, err := tx.MatchByIncomingMsgSig(s.Context(), sig)
	if err != nil {
		_ = tx.Rollback()
		return nil, err
	}

	if err := tx.Rollback(); err != nil {
		return nil, err
	}

	if chunk != nil {
		s.logger.Debug(
			"Found matching incoming message",
			"MinSequenceNumber", sig.MinSequenceNumber,
			"MinStreamID", sig.MinStreamID,
			"Sender", sig.Sender,
			"Receiver", sig.Receiver,
			"Label", sig.Label,
			"SequenceNumber", chunk.SequenceNumber,
			"StreamID", chunk.StreamID,
			"MsgID", chunk.MsgID,
			"HashSoFar", chunk.HashSoFar,
		)
		return chunk, nil
	}

	s.logger.Debug(
		"No matching incoming message was found",
		"MinSequenceNumber", sig.MinSequenceNumber,
		"MinStreamID", sig.MinStreamID,
		"Sender", sig.Sender,
		"Receiver", sig.Receiver,
		"Label", sig.Label,
	)

	return nil, ErrNoMatchingMessage
}

func (s *ReplaySession) matchAnyMsg(sig database.AnyMessageSignature) (*database.Chunk, error) {
	func() {
		s.mutex.Lock()
		defer s.mutex.Unlock()

		sig.MinSequenceNumber = s.sequenceNumber

		lastClaimedID := s.lastClaimedStreams.GetLastClaimedID(sig)
		sig.MinStreamID = max(sig.MinStreamID, lastClaimedID+1)

		if lastClaimedID > 0 && sig.MinStreamID == lastClaimedID+1 {
			s.logger.Debug("matchAnyMsg(): used claim cache", "minStreamID", sig.MinStreamID)
		}
	}()

	tx, err := s.chunkdb.Begin()
	if err != nil {
		return nil, err
	}

	chunk, err := tx.MatchByRoles(s.Context(), sig)
	if err != nil {
		_ = tx.Rollback()
		return nil, err
	}

	if err := tx.Rollback(); err != nil {
		return nil, err
	}

	if chunk != nil {
		s.logger.Debug(
			"Found matching message",
			"MinSequenceNumber", sig.MinSequenceNumber,
			"MinStreamID", sig.MinStreamID,
			"ServerRole", sig.ServerRole,
			"AgentRole", sig.AgentRole,
			"Label", sig.Label,
			"SequenceNumber", chunk.SequenceNumber,
			"StreamID", chunk.StreamID,
			"MsgID", chunk.MsgID,
			"HashSoFar", chunk.HashSoFar,
		)
		return chunk, nil
	}

	s.logger.Debug(
		"No matching message was found",
		"MinSequenceNumber", sig.MinSequenceNumber,
		"MinStreamID", sig.MinStreamID,
		"ServerRole", sig.ServerRole,
		"AgentRole", sig.AgentRole,
		"Label", sig.Label,
	)

	return nil, ErrNoMatchingMessage
}

func (s *ReplaySession) matchOutgoingMsg(sig database.OutgoingMessageSignature) (*database.Chunk, error) {
	func() {
		s.mutex.Lock()
		defer s.mutex.Unlock()

		lastClaimedID := s.lastClaimedStreams.GetLastClaimedID(sig)

		sig.MinSequenceNumber = max(sig.MinSequenceNumber, s.sequenceNumber)
		sig.MinStreamID = max(sig.MinStreamID, lastClaimedID+1)

		if lastClaimedID > 0 && sig.MinStreamID == lastClaimedID+1 {
			s.logger.Debug("matchOutgoingMsg(): used claim cache", "minStreamID", sig.MinStreamID)
		}
	}()

	s.logger.Debug(
		"Matching an outgoing message",
		"MinSequenceNumber", sig.MinSequenceNumber,
		"MinStreamID", sig.MinStreamID,
		"Sender", sig.Sender,
		"Receiver", sig.Receiver,
		"Label", sig.Label,
		"ChunkNumber", sig.ChunkNumber,
		"HashSoFar", sig.HashSoFar,
		"EndOfMessage", sig.EndOfMessage,
	)

	tx, err := s.chunkdb.Begin()
	if err != nil {
		return nil, err
	}

	chunk, err := tx.MatchByOutgoingMsgSig(s.Context(), sig)
	if chunk != nil {
		s.logger.Debug(
			"Found a matching outgoing message",
			"MinSequenceNumber", sig.MinSequenceNumber,
			"MinStreamID", sig.MinStreamID,
			"Sender", sig.Sender,
			"Receiver", sig.Receiver,
			"Label", sig.Label,
			"ChunkNumber", sig.ChunkNumber,
			"HashSoFar", sig.HashSoFar,
			"EndOfMessage", sig.EndOfMessage,
			"SequenceNumber", chunk.SequenceNumber,
			"StreamID", chunk.StreamID,
			"MsgID", chunk.MsgID,
		)
	} else {
		s.logger.Debug(
			"Could not match outgoing message",
			"err", err,
			"MinSequenceNumber", sig.MinSequenceNumber,
			"MinStreamID", sig.MinStreamID,
			"Sender", sig.Sender,
			"Receiver", sig.Receiver,
			"Label", sig.Label,
			"ChunkNumber", sig.ChunkNumber,
			"HashSoFar", sig.HashSoFar,
			"EndOfMessage", sig.EndOfMessage,
		)
	}

	if err := tx.Rollback(); err != nil {
		return nil, err
	}

	return chunk, err
}

type streamReplayChunkSource struct {
	chunkCh       chan database.Chunk
	chunkChClosed bool
	inUse         bool
}

func newStreamReplayChunkStream() *streamReplayChunkSource {
	return &streamReplayChunkSource{
		chunkCh: make(chan database.Chunk),
	}
}

func (s *streamReplayChunkSource) ChunkChannel() chan database.Chunk {
	return s.chunkCh
}

func (s *streamReplayChunkSource) Close() {
	if !s.chunkChClosed {
		close(s.chunkCh)
		s.chunkChClosed = true
	}
}

func (s *streamReplayChunkSource) IsInUse() bool {
	return s.inUse
}

func (s *streamReplayChunkSource) SetInUse() {
	s.inUse = true
}
