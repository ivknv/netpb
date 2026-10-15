package replay

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"runtime/debug"
	"sync"
	"sync/atomic"
	"time"

	"github.com/ivknv/netpb/pkg/playbookstore"
	"github.com/ivknv/netpb/pkg/replay/broker"
	"github.com/ivknv/netpb/pkg/replay/stalldeadline"
	"github.com/ivknv/netpb/pkg/types"
)

// [ReplaySession] manages the replay of a previously recorded playbook.
//
// Chunk dispatch loop runs in a background goroutine (started by
// [ReplaySession.Start]) that reads chunks from the playbook sequentially and
// feeds them into a broker, which ensures the chunks are delivered in the
// original recorded order to all the subscribers.
//
// [ReplaySession.Cancel] can be used to abort a session early.
// [ReplaySession.Close] must be always called to release resources after
// completion.
//
// A [StallDeadline] monitors for deadlocks: if the configured
// [ReplaySessionConfig.StallTimeout] elapses with no chunk dispatch progress,
// the session is cancelled with [ErrReplayStall].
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
	publisher           broker.Publisher
	stallDeadline       *stalldeadline.StallDeadline

	done                atomic.Bool
	sequenceNumber      atomic.Int64
	finalSequenceNumber types.SequenceNumber

	playbook playbookstore.ReplayInput
}

// Configuration for [ReplaySession].
type ReplaySessionConfig struct {
	// StallTimeout is the maximum duration the session may spend without
	// dispatching a chunk before it is cancelled with [ErrReplayStalled].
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

// NewReplaySession creates a new replay session with the provided playbook and
// configuration.
func NewReplaySession(
	playbook playbookstore.ReplayInput,
	config ReplaySessionConfig,
) *ReplaySession {
	session := ReplaySession{
		config:              config,
		conversationReplays: make(map[types.ConversationReplayID]*ConversationReplay),
		playbook:            playbook,
	}

	session.broker = broker.NewChunkBroker(
		playbook.QueryChunk,
		playbook.QueryConversation,
		playbook.CheckConversationState,
	)
	session.publisher = session.broker.Publisher()
	session.stallDeadline = stalldeadline.NewStallDeadline(
		config.StallTimeout,
		func() { session.Cancel(ErrReplayStalled) },
	)

	return &session
}

// Start starts the background goroutine that dispatches chunks, which
// effectively drives the entire replay process.
//
// sessionCtx is used as a parent context for the background dispatch loop.
// After this function succeeds and returns, [ReplaySession.Context] and
// [ReplaySession.Cancel] can be used to check and cancel the replay session's
// context.
//
// This function must not be called more than once per replay session instance
// after it succeeds.
//
// Before the session is started, this function first queries the playbook to
// get the final sequence number in the playbook. If the playbook is empty,
// it's marked as done immediately without starting the dispatch loop. startCtx,
// unlike sessionCtx is used only for this function call.
//
// If the query fails, an error is returned, the dispatch loop is not started.
func (s *ReplaySession) Start(startCtx context.Context, sessionCtx context.Context) error {
	finalSequenceNumber, err := s.playbook.GetFinalSequenceNumber(startCtx)
	if err != nil {
		return err
	}

	ctx, cancel := context.WithCancelCause(sessionCtx)
	s.ctx, s.cancel = ctx, cancel

	s.finalSequenceNumber = finalSequenceNumber
	if finalSequenceNumber == 0 {
		s.done.Store(true)
		s.Cancel(ErrReplayDone)

		s.config.Logger.Debug("Playbook is empty, nothing to replay")
		return nil
	}

	s.wg.Go(func() {
		defer func() {
			if err := recover(); err != nil {
				s.config.Logger.Error("Panic in the dispatch loop", "err", err, "stack", debug.Stack())
				s.Cancel(fmt.Errorf("panic: %v\n%s", err, debug.Stack()))
			}

			if ctx.Err() != nil && !errors.Is(context.Cause(ctx), ErrReplayDone) {
				s.config.Logger.Error("Context error", "cause", context.Cause(ctx))
			}

			s.stallDeadline.Stop()
			s.config.Logger.Info("Dispatch loop exited")
		}()

		err := s.dispatchLoop(ctx)
		s.Cancel(err)
	})

	return nil
}

// Wait waits until the background dispatch loop exits.
func (s *ReplaySession) Wait() {
	s.wg.Wait()
}

// Replay session's context.
func (s *ReplaySession) Context() context.Context {
	return s.ctx
}

// Cancel cancels the replay session's context with cause, which is effectively
// a session-wide error. If the background dispatch loop is not running, does
// nothing.
func (s *ReplaySession) Cancel(cause error) {
	if s.cancel == nil {
		return
	}

	if s.Context().Err() == nil {
		if cause == nil {
			cause = context.Canceled
		}

		s.config.Logger.Info("Cancelling context", "cause", cause)
		s.cancel(cause)
	}
}

// Close the replay session, release its associated resources. If the session
// is still running, the context will be canceled with nil cause first.
func (s *ReplaySession) Close() error {
	s.config.Logger.Info("Closing replay session")

	if s.done.Load() {
		s.Cancel(ErrReplayDone)
	} else {
		s.Cancel(ErrReplayCanceled)
	}

	s.Wait()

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
	return s.done.Load()
}

// BeginConversation creates a new [ConversationReplay] instance for the given
// role pair.
//
// agentRole and serverRole are opaque labels that must match the roles
// used during recording.
//
// Possible errors:
//   - [ErrReplayDone] when session is already done
//   - context errors.
//
// On success, returns a new [ConversationReplay] instance.
func (s *ReplaySession) BeginConversation(agentRole types.AgentRole, serverRole types.ServerRole) (*ConversationReplay, error) {
	s.mutex.Lock()
	defer s.mutex.Unlock()

	if s.IsDone() {
		return nil, ErrReplayDone
	}

	if s.ctx.Err() != nil {
		return nil, s.ctx.Err()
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
			Subscriber: sub,
			AckChunkCallback: func(seqNum types.SequenceNumber) {
				if seqNum >= s.finalSequenceNumber {
					s.done.Store(true)
					s.config.Logger.Info("Replay session is done")
				}
			},
			StallDeadline: s.stallDeadline,
		},
	)
	s.conversationReplays[replayID] = conversationReplay

	return conversationReplay, nil
}

// DeleteConversation deletes the conversation replay with ID replayID from the
// replay session.
func (s *ReplaySession) DeleteConversation(replayID types.ConversationReplayID) {
	s.mutex.Lock()
	defer s.mutex.Unlock()

	delete(s.conversationReplays, replayID)
}

// GetConversationReplay retrieves a [ConversationReplay] instance that was
// previously created with [ReplaySession.BeginConversation]. If there's no
// active instance with the specified ID, returns nil.
func (s *ReplaySession) GetConversationReplay(replayID types.ConversationReplayID) *ConversationReplay {
	s.mutex.Lock()
	defer s.mutex.Unlock()

	return s.conversationReplays[replayID]
}

// SequenceNumber returns the sequence number of the current or last chunk that
// is being processed by the replay session's dispatch loop. This value gets
// updated every time the dispatch loop progresses.
func (s *ReplaySession) SequenceNumber() types.SequenceNumber {
	return types.SequenceNumber(s.sequenceNumber.Load())
}

// ChunkSize returns the chunk size that is used within the replayed session.
func (s *ReplaySession) ChunkSize() int {
	return s.playbook.ChunkSize()
}

// StallTimeout returns the stall timeout that is used within the replayed session.
func (s *ReplaySession) StallTimeout() time.Duration {
	return s.stallDeadline.Timeout()
}

// Config returns the replay session's configuration.
func (s *ReplaySession) Config() ReplaySessionConfig {
	return s.config
}

func (s *ReplaySession) dispatchLoop(ctx context.Context) error {
	chunks := s.playbook.GetAllChunks(ctx)

	for chunk, err := range chunks {
		if err != nil {
			return err
		}

		if ctx.Err() != nil {
			return ctx.Err()
		}

		s.config.Logger.Debug(
			"Next chunk",
			"SequenceNumber", chunk.SequenceNumber,
			"ConversationID", chunk.ConversationID,
			"ChunkNumber", chunk.ChunkNumber,
			"Sender", chunk.Sender,
			"Receiver", chunk.Receiver,
		)

		s.sequenceNumber.Store(int64(chunk.SequenceNumber))

		// We reset the stall deadline every time there's progress in the
		// replay session (every time we get the next chunk).
		s.stallDeadline.Heartbeat()

		if err := s.publisher.PublishChunk(ctx, *chunk); err != nil {
			return err
		}
	}

	return ErrReplayDone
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
			s.DeleteConversation(id)
		}
	}
}
