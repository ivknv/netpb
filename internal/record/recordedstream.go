package record

import (
	"fmt"
	"sync"

	"github.com/ivknv/netpb/internal/common"
	"github.com/ivknv/netpb/pkg/database"
	"github.com/ivknv/netpb/pkg/types"
)

// Provides an interface to record messages as part of the stream.
type RecordedStream struct {
	id        types.StreamID
	chunkSize int

	session *RecordSession
	conversation *RecordedConversation
	slot types.Slot

	mutex         sync.Mutex
	currentWriter *MessageWriter
	hasher        *common.ChunkHasher

	finalized bool
}

// ID returns the stream ID.
func (s *RecordedStream) ID() types.StreamID {
	return s.id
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
func (s *RecordedStream) StartNewMessage(sender types.Sender, receiver types.Receiver) (*MessageWriter, error) {
	s.mutex.Lock()
	defer s.mutex.Unlock()

	if s.finalized {
		return nil, fmt.Errorf("cannot start new message: %w", ErrStreamIsFinalized)
	}

	if s.currentWriter != nil {
		return nil, fmt.Errorf("cannot start new message: %w", ErrUnfinishedMessage)
	}

	msgID := s.session.allocateNewMsgID()

	writer := NewMessageWriter(
		&streamMessageWriterOutput{stream: s},
		s.hasher,
		MessageHeaders{
			StreamID: s.id,
			Slot:     s.slot,
			MsgID:    msgID,
			Sender:   sender,
			Receiver: receiver,
		},
		s.chunkSize,
	)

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
	return s.session.finalizeStream(s)
}

type streamMessageWriterOutput struct {
	stream *RecordedStream
}

func (o *streamMessageWriterOutput) WriteChunk(chunk database.Chunk) error {
	return o.stream.session.writeChunk(o.stream.conversation.hasher, chunk)
}

func (o *streamMessageWriterOutput) Close() error {
	o.stream.mutex.Lock()
	defer o.stream.mutex.Unlock()

	o.stream.currentWriter = nil
	return nil
}
