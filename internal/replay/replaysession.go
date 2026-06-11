package replay

import (
	"context"
	"sync"
	"time"

	"github.com/ivknv/netpb/internal/database"
)

type replaySessionMatcherInterface struct {
	tx *database.ChunkDatabaseTx
	session *ReplaySession
}

func (i *replaySessionMatcherInterface) Match(sig database.SendFlowSignature) (*database.Chunk, error) {
	sig.MinSequenceNumber = max(i.session.SequenceNumber(), sig.MinSequenceNumber)
	return i.tx.MatchConversationBySendSig(i.session.Context(), sig)
}

func (i *replaySessionMatcherInterface) Close() error {
	return i.tx.Rollback()
}

func newReplaySessionMatcherInterface(session *ReplaySession, tx *database.ChunkDatabaseTx) *replaySessionMatcherInterface {
	return &replaySessionMatcherInterface{session: session, tx: tx}
}

type conversationReplayChunkStream struct {
	chunkCh       chan database.Chunk
	chunkChClosed bool
	inUse         bool
}

func newConversationReplayChunkStream() *conversationReplayChunkStream {
	return &conversationReplayChunkStream{
		chunkCh: make(chan database.Chunk),
	}
}

func (s *conversationReplayChunkStream) ChunkChannel() chan database.Chunk {
	return s.chunkCh
}

func (s *conversationReplayChunkStream) Close() {
	if !s.chunkChClosed {
		close(s.chunkCh)
		s.chunkChClosed = true
	}
}

func (s *conversationReplayChunkStream) IsInUse() bool {
	return s.inUse
}

func (s *conversationReplayChunkStream) SetInUse() {
	s.inUse = true
}


type ReplaySession struct {
	ctx             context.Context
	cancel          context.CancelCauseFunc
	chunkdb         *database.ChunkDatabase
	tx              *database.ChunkDatabaseTx
	mutex           sync.Mutex
	chunkCh         chan database.ChunkOrError
	sequenceNumber  int64
	wg              sync.WaitGroup
	done            bool
	conversations   map[int64]*conversationReplayChunkStream
	stallDeadline   *StallDeadline
}

type ReplaySessionConfig struct {
	StallTimeout time.Duration
}

func OpenReplaySession(
	parentCtx context.Context,
	dbPath string,
	config ReplaySessionConfig,
) (*ReplaySession, error) {
	ctx, cancel := context.WithCancelCause(parentCtx)

	defaultChunkSize := database.DefaultChunkSize
	db, err := database.OpenChunkDatabase(ctx, dbPath, defaultChunkSize)
	if err != nil {
		cancel(err)
		return nil, err
	}

	tx, err := db.Begin()
	if err != nil {
		db.Close()
		cancel(err)
		return nil, err
	}

	session := ReplaySession{
		ctx:           ctx,
		cancel:        cancel,
		chunkdb:       db,
		tx:            tx,
		chunkCh:       make(chan database.ChunkOrError),
		conversations: make(map[int64]*conversationReplayChunkStream),
		stallDeadline: NewStallDeadline(config.StallTimeout, func() { cancel(ErrStall) }),
	}

	session.wg.Go(func() {
		defer func() {
			session.stallDeadline.Stop()
			session.cleanupConversations()
			session.cancel(nil)
		}()

		go tx.GetAllChunks(session.ctx, session.chunkCh)

		for {
			select {
			case <-session.Context().Done():
				return
			case chunkOrError, ok := <-session.chunkCh:
				if !ok {
					session.setDone(true)
					return
				} else if chunkOrError.Err != nil {
					session.cancel(chunkOrError.Err)
					return
				}

				session.setSequenceNumber(chunkOrError.Chunk.SequenceNumber)
				conv := session.getConversation(chunkOrError.Chunk.ConversationID)

				// We reset the stall deadline every time there's progress in
				// the replay session (every time there's chunk flow). This
				// works for both send and receive directions, since they both
				// involve reading from the chunk channel.
				session.stallDeadline.Heartbeat()

				select {
				case conv.ChunkChannel() <- *chunkOrError.Chunk:
					if chunkOrError.Chunk.EndOfConversation {
						session.closeAndDeleteConversation(chunkOrError.Chunk.ConversationID)
					}
				case <-session.Context().Done():
					return
				}
			}
		}
	})

	return &session, nil
}

func (s *ReplaySession) Context() context.Context {
	return s.ctx
}

func (s *ReplaySession) Cancel(cause error) {
	s.cancel(cause)
}

func (s *ReplaySession) setSequenceNumber(sequenceNumber int64) {
	s.mutex.Lock()
	defer s.mutex.Unlock()

	s.sequenceNumber = sequenceNumber
}

func (s *ReplaySession) getConversation(conversationID int64) *conversationReplayChunkStream {
	s.mutex.Lock()
	defer s.mutex.Unlock()

	conversation, ok := s.conversations[conversationID]
	if !ok {
		conversation = newConversationReplayChunkStream()
		s.conversations[conversationID] = conversation
	}

	return conversation
}

func (s *ReplaySession) UseConversation(conversationID int64) chan database.Chunk {
	conversation := s.getConversation(conversationID)

	s.mutex.Lock()
	defer s.mutex.Unlock()

	if conversation.IsInUse() {
		return nil
	}

	conversation.SetInUse()
	return conversation.ChunkChannel()
}

func (s *ReplaySession) closeAndDeleteConversation(conversationID int64) {
	s.mutex.Lock()
	defer s.mutex.Unlock()

	s.conversations[conversationID].Close()
	delete(s.conversations, conversationID)
}

func (s *ReplaySession) cleanupConversations() {
	s.mutex.Lock()
	defer s.mutex.Unlock()

	for conversationID, chunkStream := range s.conversations {
		chunkStream.Close()
		delete(s.conversations, conversationID)
	}
}

func (s *ReplaySession) Close() error {
	s.cancel(nil)
	s.wg.Wait()

	if s.tx != nil {
		err := s.tx.Rollback()
		if err != nil {
			if s.chunkdb != nil {
				s.chunkdb.Close()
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

func (s *ReplaySession) setDone(value bool) {
	s.mutex.Lock()
	defer s.mutex.Unlock()

	s.done = value
}

func (s *ReplaySession) IsDone() bool {
	s.mutex.Lock()
	defer s.mutex.Unlock()

	return s.done
}

func (s *ReplaySession) BeginConversation(clientRole string, serverRole string) *ConversationReplay {
	return newConversationReplay(s, clientRole, serverRole)
}

func (s *ReplaySession) makeSendFlowMatcher(sender string, receiver string) (*SendFlowMatcher, error) {
	s.mutex.Lock()
	defer s.mutex.Unlock()

	tx, err := s.chunkdb.Begin()
	if err != nil {
		return nil, err
	}

	return NewSendFlowMatcher(
		sender,
		receiver,
		s.chunkdb.ChunkSize,
		newReplaySessionMatcherInterface(s, tx),
	), nil
}

func (s *ReplaySession) matchRecvFlow(sender string, receiver string) (*database.Chunk, error) {
	s.mutex.Lock()
	defer s.mutex.Unlock()

	tx, err := s.chunkdb.Begin()
	if err != nil {
		return nil, err
	}

	chunk, err := tx.MatchConversationByRecvSig(
		s.Context(),
		database.RecvFlowSignature{
			MinSequenceNumber: s.sequenceNumber,
			Sender:            sender,
			Receiver:          receiver,
		},
	)
	if err != nil {
		tx.Rollback()
		return nil, err
	}

	if err := tx.Rollback(); err != nil {
		return nil, err
	}

	if chunk != nil {
		return chunk, nil
	}

	return nil, ErrNoMatchingFlow
}

func (s *ReplaySession) SequenceNumber() int64 {
	s.mutex.Lock()
	defer s.mutex.Unlock()

	return s.sequenceNumber
}

func (s *ReplaySession) ChunkSize() int {
	return s.chunkdb.ChunkSize
}
