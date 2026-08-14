package replay

import (
	"context"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/ivknv/netpb/internal/replay/stalldeadline"
	"github.com/ivknv/netpb/pkg/database"
	"github.com/ivknv/netpb/pkg/types"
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
	ctx    context.Context
	cancel context.CancelCauseFunc
	wg     sync.WaitGroup
	logger *slog.Logger

	router     *streamRouter
	queries    *replayQueries
	dispatcher *replayDispatcher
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

	db, err := database.OpenPlaybook(ctx, dbPath, 0, false)
	if err != nil {
		config.Logger.Error("OpenPlaybook", "dbPath", dbPath, "err", err)

		cancel(err)
		return nil, err
	}

	config.Logger.Info("Opened replay session", "dbPath", dbPath, "chunkSize", db.ChunkSize)

	stallDeadline := stalldeadline.NewStallDeadline(config.StallTimeout, func() { cancel(ErrStall) })

	claimCache := newStreamClaimCache()
	router := newStreamRouter(ctx, config.Logger, claimCache)
	queries := newReplayQueries(ctx, config.Logger, claimCache, db)
	dispatcher := newReplayDispatcher(ctx, cancel, config.Logger, router, queries, stallDeadline)

	router.dispatcher = dispatcher

	session := ReplaySession{
		ctx:        ctx,
		cancel:     cancel,
		logger:     config.Logger,
		router:     router,
		queries:    queries,
		dispatcher: dispatcher,
	}

	session.wg.Go(dispatcher.DispatchLoop)

	return &session, nil
}

// Replay session's context.
func (s *ReplaySession) Context() context.Context {
	return s.ctx
}

// Cancel cancels replay session's context with cause.
func (s *ReplaySession) Cancel(cause error) {
	s.logger.Info("Cancelling context", "cause", cause)
	s.cancel(cause)
}

// Close the replay session, release its associated resources. If the session
// is still running, the context will be canceled with nil cause first.
func (s *ReplaySession) Close() error {
	s.logger.Info("Closing replay session")

	s.cancel(nil)
	s.wg.Wait()

	s.router.CleanupStreamReplays()

	if err := s.queries.Close(); err != nil {
		return err
	}

	return nil
}

// Returns true if the replay session is done - all recorded chunks were fully
// replayed without any errors. Otherwise, returns false.
func (s *ReplaySession) IsDone() bool {
	return s.dispatcher.IsDone()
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
//   - [ErrNoMatchingStream] when session is already done
//   - any other context error
//
// On success, returns a new [StreamReplay] instance.
func (s *ReplaySession) BeginStream(agentRole types.AgentRole, serverRole types.ServerRole) (*StreamReplay, error) {
	if s.IsDone() {
		return nil, fmt.Errorf("%w: session is already done", ErrNoMatchingStream)
	}

	if s.ctx.Err() != nil {
		return nil, context.Cause(s.ctx)
	}

	streamReplayID := s.router.AllocateStreamReplayID()

	s.logger.Debug(
		"Starting a new stream replay",
		"streamReplayID", streamReplayID,
		"agentRole", agentRole,
		"serverRole", serverRole,
	)

	streamReplay := newStreamReplay(s, streamReplayID, agentRole, serverRole)
	s.router.AddStreamReplay(streamReplay)

	return streamReplay, nil
}

// Retrieve a [StreamReplay] instance that was previously created with
// [ReplaySession.BeginStream]. If there's no active instance with the
// specified ID, returns nil.
func (s *ReplaySession) GetStreamReplay(streamReplayID types.StreamReplayID) *StreamReplay {
	return s.router.GetStreamReplay(streamReplayID)
}

// Get sequence number of the last chunk that was retrieved from the database.
// This value gets updated every time the dispatch loop progresses.
func (s *ReplaySession) SequenceNumber() types.SequenceNumber {
	return s.dispatcher.SequenceNumber()
}

// Get chunk size that is used within the replayed session.
func (s *ReplaySession) ChunkSize() int {
	return s.queries.playbook.ChunkSize()
}

// Get the stall timeout that is used within the replayed session.
func (s *ReplaySession) StallTimeout() time.Duration {
	return s.dispatcher.StallDeadline().Timeout()
}
