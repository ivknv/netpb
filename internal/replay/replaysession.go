package replay

import (
	"context"
	"iter"
	"log/slog"
	"sync"
	"time"

	"github.com/ivknv/netpb/internal/replay/broker"
	"github.com/ivknv/netpb/internal/replay/stalldeadline"
	"github.com/ivknv/netpb/pkg/database"
	"github.com/ivknv/netpb/pkg/types"
)

// [ReplaySession] manages the replay of a previously recorded session. It
// opens a database and dispatches chunks to individual streams in
// recorded sequence order.
//
// Use [OpenReplaySession] to create a session from a database file, then
// [ReplaySession.BeginConversation] to create conversation replays. Each
// conversation manages its own streams (organized into slots), which
// independently replay their incoming and outgoing messages.
//
// Chunk dispatch runs in a background goroutine that reads chunks from the
// database sequentially and feeds them into a broker, which ensures the chunks
// are delivered in the original recorded order to all the subscribers.
//
// [ReplaySession.Cancel] can be used to abort a session early.
// [ReplaySession.Close] must be always called to release resources after
// completion.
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
	config ReplaySessionConfig
	mutex  sync.Mutex

	conversationReplays map[types.ConversationReplayID]*ConversationReplay
	broker              *broker.ChunkBroker

	dispatcher *replayDispatcher

	playbook *database.Playbook
}

// Configuration for [ReplaySession].
type ReplaySessionConfig struct {
	// StallTimeout is the maximum duration the session may spend without
	// dispatching a chunk before it is cancelled with [ErrStall].
	// A zero value disables stall detection.
	StallTimeout time.Duration

	// QueryDelay is a duration of time after which the database is queried in
	// an attempt to detect a replay mismatch instead of waiting for the
	// session to stall.
	//
	// Bigger value reduces the database overhead but may delay replay mismatch
	// detection in some case. For most cases, a small value like 50
	// milliseconds is recommended.
	QueryDelay time.Duration

	// Logger that will be used by the replay session.
	Logger *slog.Logger
}

// Opens a recorded chunk database and starts a replay session. dbPath must be
// a valid SQLite URI (e.g., "file:/path/to/db?mode=ro").
//
// The session begins dispatching chunks in a background goroutine immediately.
//
// The session is tied to parentCtx: if parentCtx is cancelled, the session is
// implicitly cancelled.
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

	config.Logger.Info("Opened replay session", "dbPath", dbPath, "chunkSize", db.ChunkSize())

	stallDeadline := stalldeadline.NewStallDeadline(
		config.StallTimeout,
		func() { cancel(ErrStall) },
	)

	session := ReplaySession{
		ctx:                 ctx,
		cancel:              cancel,
		config:              config,
		conversationReplays: make(map[types.ConversationReplayID]*ConversationReplay),
		playbook:            db,
	}

	session.broker = broker.NewChunkBroker(session.queryChunk, session.queryConversation, session.checkConversationState)
	session.dispatcher = newReplayDispatcher(replayDispatcherDeps{
		Context:       ctx,
		Cancel:        cancel,
		Publisher:     session.broker.Publisher(),
		StallDeadline: stallDeadline,
		Playbook:      db,
		Logger:        config.Logger,
	})

	session.wg.Go(session.dispatcher.DispatchLoop)

	return &session, nil
}

// Replay session's context.
func (s *ReplaySession) Context() context.Context {
	return s.ctx
}

// Cancel cancels replay session's context with cause.
func (s *ReplaySession) Cancel(cause error) {
	s.config.Logger.Info("Cancelling context", "cause", cause)
	s.cancel(cause)
}

// Close the replay session, release its associated resources. If the session
// is still running, the context will be canceled with nil cause first.
func (s *ReplaySession) Close() error {
	s.config.Logger.Info("Closing replay session")

	s.cancel(nil)
	s.wg.Wait()

	s.cleanupReplays()

	s.mutex.Lock()
	defer s.mutex.Unlock()

	if s.playbook != nil {
		if err := s.playbook.Close(); err != nil {
			return err
		}

		s.playbook = nil
	}

	return nil
}

// Returns true if the replay session is done - all recorded chunks were fully
// replayed without any errors. Otherwise, returns false.
func (s *ReplaySession) IsDone() bool {
	return s.dispatcher.IsDone()
}

// Creates a new [ConversationReplay] instance for the given role pair.
//
// agentRole and serverRole are opaque labels that must match the roles
// used during recording. They will be used for matching by sender and receiver
// columns in the database.
//
// Possible errors:
//   - [ErrSessionDone] when session is already done
//   - any other context error
//
// On success, returns a new [ConversationReplay] instance.
func (s *ReplaySession) BeginConversation(agentRole types.AgentRole, serverRole types.ServerRole) (*ConversationReplay, error) {
	s.mutex.Lock()
	defer s.mutex.Unlock()

	if s.IsDone() {
		return nil, ErrSessionDone
	}

	if s.ctx.Err() != nil {
		return nil, context.Cause(s.ctx)
	}

	sub := s.broker.NewSubscriber()
	replayID := sub.ReplayID()

	s.config.Logger.Debug(
		"Starting a new conversation replay",
		"replayID", replayID,
		"agentRole", agentRole,
		"serverRole", serverRole,
	)

	conversationReplay := NewConversationReplay(
		ConversationReplayConfig{
			ReplayID:   replayID,
			ChunkSize:  s.ChunkSize(),
			AgentRole:  agentRole,
			ServerRole: serverRole,
		},
		ConversationReplayDeps{
			Subscriber:       sub,
			AckChunkCallback: s.dispatcher.AckChunk,
			StallDeadline:    s.dispatcher.StallDeadline(),
		},
	)
	s.conversationReplays[replayID] = conversationReplay

	return conversationReplay, nil
}

func (s *ReplaySession) CloseConversation(replayID types.ConversationReplayID) {
	s.mutex.Lock()
	defer s.mutex.Unlock()

	delete(s.conversationReplays, replayID)
}

// Retrieve a [ConversationReplay] instance that was previously created with
// [ReplaySession.BeginConversation]. If there's no active instance with the
// specified ID, returns nil.
func (s *ReplaySession) GetConversationReplay(replayID types.ConversationReplayID) *ConversationReplay {
	s.mutex.Lock()
	defer s.mutex.Unlock()

	return s.conversationReplays[replayID]
}

// Get sequence number of the last chunk that was retrieved from the database.
// This value gets updated every time the dispatch loop progresses.
func (s *ReplaySession) SequenceNumber() types.SequenceNumber {
	return s.dispatcher.SequenceNumber()
}

// Get chunk size that is used within the replayed session.
func (s *ReplaySession) ChunkSize() int {
	return s.playbook.ChunkSize()
}

// Get the stall timeout that is used within the replayed session.
func (s *ReplaySession) StallTimeout() time.Duration {
	return s.dispatcher.StallDeadline().Timeout()
}

func (s *ReplaySession) Config() ReplaySessionConfig {
	return s.config
}

func (s *ReplaySession) cleanupReplays() {
	s.config.Logger.Debug("Cleaning up conversation replays")

	for {
		ids := make([]types.ConversationReplayID, 0)

		func() {
			s.mutex.Lock()
			defer s.mutex.Unlock()

			for id := range s.conversationReplays {
				ids = append(ids, id)
			}
		}()

		if len(ids) == 0 {
			break
		}

		for _, id := range ids {
			s.CloseConversation(id)
		}
	}
}

func (s *ReplaySession) queryChunk(
	ctx context.Context,
	currentHashes map[types.Slot]string,
	minSequenceNumber types.SequenceNumber,
	trigger broker.SubscriptionTrigger,
) (*database.Chunk, error) {
	tx, err := s.playbook.Begin()
	if err != nil {
		return nil, err
	}
	defer func() { _ = tx.Rollback() }()

	var chunks iter.Seq2[*database.Chunk, error]
	if len(trigger.StreamHash) != 0 {
		chunks = tx.MatchByContent(
			ctx,
			database.ContentSignature{
				MinSequenceNumber: minSequenceNumber,
				HashSoFar:         trigger.StreamHash,
			},
		)
	} else {
		chunks = tx.MatchByDirection(
			ctx,
			database.DirectionSignature{
				MinSequenceNumber: minSequenceNumber,
				PreviousHash:      currentHashes[trigger.Slot],
				Slot:              trigger.Slot,
				Sender:            trigger.Sender,
				Receiver:          trigger.Receiver,
			},
		)
	}

	needStateCheck := len(currentHashes) > 1 || (len(currentHashes) == 1 && currentHashes[trigger.Slot] == "")

	for chunk, err := range chunks {
		if err != nil {
			return nil, err
		}

		// Avoid clearly unnecessary database queries
		if needStateCheck {
			ok, err := s.checkConversationState(ctx, chunk.ConversationID, currentHashes)
			if err != nil {
				return nil, err
			}

			if !ok {
				continue
			}
		}

		return chunk, nil
	}

	return nil, nil
}

func (s *ReplaySession) queryConversation(
	ctx context.Context,
	conversationID types.ConversationID,
) iter.Seq2[*database.Chunk, error] {
	return func(yield func(*database.Chunk, error) bool) {
		tx, err := s.playbook.Begin()
		if err != nil {
			_ = yield(nil, err)
			return
		}
		defer func() { _ = tx.Rollback() }()

		for chunk, err := range tx.GetConversationChunks(ctx, conversationID) {
			if !yield(chunk, err) {
				return
			}
		}
	}
}

func (s *ReplaySession) checkConversationState(
	ctx context.Context,
	conversationID types.ConversationID,
	currentHashes map[types.Slot]string,
) (bool, error) {
	tx, err := s.playbook.Begin()
	if err != nil {
		return false, err
	}
	defer func() { _ = tx.Rollback() }()

	for _, hash := range currentHashes {
		if hash == "" {
			continue
		}

		sig := database.ContentSignature{ConversationID: conversationID, HashSoFar: hash}
		found := false
		for _, err := range tx.MatchByContent(ctx, sig) {
			if err != nil {
				return false, err
			}

			found = true
			break
		}

		if !found {
			return false, nil
		}
	}

	return true, nil
}
