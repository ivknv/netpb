package record

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"

	"github.com/ivknv/netpb/pkg/database"
	"github.com/ivknv/netpb/pkg/types"
)

// [RecordSession] manages a single recording session. It's safe for concurrent
// use.
type RecordSession struct {
	mutex              sync.Mutex
	output             RecordOutput
	lastSequenceNumber types.SequenceNumber
	lastConversationID atomic.Int64
	conversations      map[types.ConversationID]*RecordedConversation
}

// NewRecordSession creates a new recording session with specified output.
func NewRecordSession(output RecordOutput) *RecordSession {
	return &RecordSession{
		output:        output,
		conversations: make(map[types.ConversationID]*RecordedConversation),
	}
}

// Start recording a new conversation. Returns a [RecordedConversation]
// instance, which allows recording conversation's streams.
func (s *RecordSession) StartNewConversation() *RecordedConversation {
	conversationID := s.allocateNewConversationID()
	conversation := RecordedConversation{
		id:        conversationID,
		chunkSize: s.output.ChunkSize(),
		session:   s,
		slots:     make(map[types.Slot]*RecordedStream),
	}

	s.mutex.Lock()
	defer s.mutex.Unlock()

	s.conversations[conversationID] = &conversation
	return &conversation
}

// Get an instance of [RecordedConversation] for the given conversation ID. If
// the instance is not found, returns nil.
func (s *RecordSession) GetConversation(conversationID types.ConversationID) *RecordedConversation {
	s.mutex.Lock()
	defer s.mutex.Unlock()

	return s.conversations[conversationID]
}

// Save persists all recorded data to the output. The session must not be used
// after this method succeeds. This method does not close the session.
//
// If there are unfinished conversations, fails with [ErrUnfinishedConversations].
func (s *RecordSession) Save() error {
	s.mutex.Lock()
	defer s.mutex.Unlock()

	if len(s.conversations) != 0 {
		return fmt.Errorf("cannot save playbook: %w", ErrUnfinishedConversations)
	}

	return s.output.Save()
}

// Discards all unsaved data and closes the session. The session must not be
// used after this method returns.
func (s *RecordSession) Close() error {
	s.mutex.Lock()
	defer s.mutex.Unlock()

	for conversationID := range s.conversations {
		delete(s.conversations, conversationID)
	}

	return s.output.Close()
}

func (s *RecordSession) allocateNewConversationID() types.ConversationID {
	return types.ConversationID(s.lastConversationID.Add(1))
}

func (s *RecordSession) deleteConversation(conversationID types.ConversationID) {
	s.mutex.Lock()
	defer s.mutex.Unlock()

	delete(s.conversations, conversationID)
}

func (s *RecordSession) writeChunk(ctx context.Context, chunk database.Chunk) error {
	s.mutex.Lock()
	defer s.mutex.Unlock()

	chunk.SequenceNumber = s.lastSequenceNumber + 1

	if err := s.output.WriteChunk(ctx, chunk); err != nil {
		return err
	}

	s.lastSequenceNumber = chunk.SequenceNumber

	return nil
}
