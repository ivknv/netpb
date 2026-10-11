package record

import (
	"context"
	"fmt"
	"sync"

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
	finalized      bool

	hash               string
	nextSequenceNumber types.SequenceNumber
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
		s.hash,
		s.lastMsgHeaders,
		s.chunkSize,
	)

	s.lastMsgHeaders.MsgNumber++
	s.currentWriter = writer

	return writer, nil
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
	// We assume that there is only writer per stream, this is enforced by
	// [RecordedStream.StartNewMessage]'s semantics. It eliminates the risk of
	// concurrent access/modification of these 2 stream fields used here.

	// Avoid orphaning sequence numbers in case we try to write the same
	// chunk again after an error.
	if o.stream.nextSequenceNumber == 0 {
		o.stream.nextSequenceNumber = o.stream.session.allocateNewSequenceNumber()
	}

	chunk.SequenceNumber = o.stream.nextSequenceNumber
	if err := o.stream.session.output.WriteChunk(o.ctx, chunk); err != nil {
		return err
	}

	o.stream.hash = chunk.HashSoFar
	o.stream.nextSequenceNumber = 0

	return nil
}

func (o *streamMessageWriterOutput) Close() error {
	o.stream.mutex.Lock()
	defer o.stream.mutex.Unlock()

	o.stream.currentWriter = nil
	return nil
}
