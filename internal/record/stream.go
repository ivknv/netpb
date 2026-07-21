package record

import (
	"fmt"
	"sync"

	"github.com/ivknv/netpb/internal/common"
	"github.com/ivknv/netpb/pkg/types"
	"github.com/ivknv/netpb/pkg/database"
)

// Provides an interface to record messages as part of the stream.
type Stream struct {
	id        types.StreamID
	chunkSize int

	session *RecordSession

	mutex         sync.Mutex
	currentWriter *MessageWriter
	hasher        *common.ChunkHasher

	finalized bool
}

// Returns the stream ID.
func (s *Stream) ID() types.StreamID {
	return s.id
}

// Starts recording a new message. If there's an unfinished message, will fail with
// [ErrUnfinishedMessage].
func (s *Stream) StartNewMessage(sender types.Sender, receiver types.Receiver) (*MessageWriter, error) {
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
func (s *Stream) Close() error {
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
func (s *Stream) Finalize() error {
	return s.session.finalizeStream(s)
}

type streamMessageWriterOutput struct {
	stream *Stream
}

func (o *streamMessageWriterOutput) WriteChunk(chunk database.Chunk) error {
	return o.stream.session.writeChunk(chunk)
}

func (o *streamMessageWriterOutput) Close() error {
	o.stream.mutex.Lock()
	defer o.stream.mutex.Unlock()

	o.stream.currentWriter = nil
	return nil
}
