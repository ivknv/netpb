package record

import (
	"context"
	"fmt"
	"sync"

	"github.com/ivknv/netpb/internal/common"
	"github.com/ivknv/netpb/pkg/database"
	"github.com/ivknv/netpb/pkg/types"
)

// Provides an interface to record messages as part of the stream.
type RecordedStream struct {
	chunkSize int

	session      *RecordSession
	conversation *RecordedConversation
	slot         types.Slot

	mutex          sync.Mutex
	currentWriter  *MessageWriter
	lastMsgHeaders MessageHeaders
	hasher         *common.ChunkHasher

	finalized bool
}

// Slot returns the stream's slot number.
func (s *RecordedStream) Slot() types.Slot {
	return s.slot
}

// IsFinalized returns true, if the stream has been finalized, returns false otherwise.
func (s *RecordedStream) IsFinalized() bool {
	s.mutex.Lock()
	defer s.mutex.Unlock()

	return s.finalized
}

// Starts recording a new message. If there's an unfinished message, will fail with
// [ErrUnfinishedMessage].
func (s *RecordedStream) StartNewMessage(
	ctx context.Context,
	sender types.Sender,
	receiver types.Receiver,
	endOfStream bool,
	endOfConversation bool,
) (*MessageWriter, error) {
	s.mutex.Lock()
	defer s.mutex.Unlock()

	if s.finalized {
		return nil, fmt.Errorf("cannot start new message: %w", ErrStreamFinalized)
	}

	if s.currentWriter != nil {
		return nil, fmt.Errorf("cannot start new message: %w", ErrUnfinishedMessage)
	}

	s.lastMsgHeaders.ConversationID = s.conversation.ID()
	s.lastMsgHeaders.Slot = s.slot
	s.lastMsgHeaders.Sender = sender
	s.lastMsgHeaders.Receiver = receiver
	s.lastMsgHeaders.EndOfStream = endOfStream
	s.lastMsgHeaders.EndOfConversation = endOfConversation

	writer := NewMessageWriter(
		&streamMessageWriterOutput{ctx: ctx, stream: s},
		s.hasher,
		s.lastMsgHeaders,
		s.chunkSize,
	)

	s.lastMsgHeaders.MsgNumber++
	s.currentWriter = writer

	return writer, nil
}

// Close the current writer if it's still active
func (s *RecordedStream) Close() error {
	s.mutex.Lock()
	defer s.mutex.Unlock()

	if s.currentWriter != nil {
		return s.currentWriter.Close()
	}

	return nil
}

// Finalize the stream. After the stream is finalized it can no
// longer be accessed.
//
// If there's an unfinished message, will fail with [ErrUnfinishedMessage].
func (s *RecordedStream) Finalize() error {
	s.conversation.mutex.Lock()
	defer s.conversation.mutex.Unlock()

	s.mutex.Lock()
	defer s.mutex.Unlock()

	if s.currentWriter != nil {
		return fmt.Errorf("cannot finalize stream: %w", ErrUnfinishedMessage)
	}

	s.finalized = true

	return nil
}

type streamMessageWriterOutput struct {
	ctx    context.Context
	stream *RecordedStream
}

func (o *streamMessageWriterOutput) WriteChunk(chunk database.Chunk) error {
	return o.stream.session.writeChunk(o.ctx, chunk)
}

func (o *streamMessageWriterOutput) Close() error {
	o.stream.mutex.Lock()
	defer o.stream.mutex.Unlock()

	o.stream.currentWriter = nil
	return nil
}
