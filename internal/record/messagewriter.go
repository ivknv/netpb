package record

import (
	"errors"

	"github.com/ivknv/netpb/internal/common"
	"github.com/ivknv/netpb/pkg/database"
)

type MessageWriterOutput interface {
	// Write a chunk (e.g. to a database). Chunk's sequence number should be
	// automatically assigned by this method.
	WriteChunk(chunk database.Chunk) error

	// Close the output
	Close() error
}

// [MessageWriter] provides an [io.Writer]-like interface for writing chunks
// into a session database as a single message. Written data is automatically
// merged into chunks of fixed size.
type MessageWriter struct {
	output          MessageWriterOutput
	chunkSize       int
	msgHeaders      MessageHeaders
	lastHash        string
	lastChunkNumber int64

	accumulator *common.ChunkAccumulator
}

// NewMessageWriter creates a new [MessageWriter] instance. output is an
// instance of [MessageWriterOutput] that determines how the chunks are
// actually written, initialHash is the chunk hash that precedes the message
// start, headers specifies message metadata, chunkSize specifies the maximum
// chunk size.
func NewMessageWriter(
	output MessageWriterOutput,
	initialHash string,
	headers MessageHeaders,
	chunkSize int,
) *MessageWriter {
	w := MessageWriter{
		output:          output,
		chunkSize:       chunkSize,
		msgHeaders:      headers,
		lastHash:        initialHash,
		lastChunkNumber: -1,
	}
	w.accumulator = common.NewChunkAccumulator(chunkSize)

	return &w
}

// Flush the buffer and close the writer.
func (w *MessageWriter) Close() error {
	if w.output == nil {
		return nil
	}

	if err := w.Flush(); err != nil {
		return err
	}

	if err := w.output.Close(); err != nil {
		return err
	}

	w.output = nil

	return nil
}

// Write buffered data into the database
func (w *MessageWriter) Flush() error {
	if len(w.accumulator.CurrentChunk()) > 0 || w.lastChunkNumber < 0 {
		if err := w.accumulator.Finalize(w.flush); err != nil {
			return err
		}
	}

	return nil
}

// Write chunks into the database. Data is accumulated in an
// internal buffer. If after writing, buffer's size exceeds configured chunk
// size, the chunk is appended to the database.
func (w *MessageWriter) Write(dataChunk []byte) (n int, err error) {
	if w.output == nil {
		return 0, errors.New("MessageWriter is not open")
	}

	return w.accumulator.Write(dataChunk, w.flush)
}

func (w *MessageWriter) flush(buf []byte, endOfMsg bool) error {
	if len(buf) > w.chunkSize || (len(buf) < w.chunkSize && !endOfMsg) {
		panic(errors.New("invalid chunk size in MessageWriter.flush()"))
	}

	chunkNumber := w.lastChunkNumber + 1

	chunk := database.Chunk{
		ConversationID:    w.msgHeaders.ConversationID,
		Slot:              w.msgHeaders.Slot,
		MsgNumber:         w.msgHeaders.MsgNumber,
		ChunkNumber:       chunkNumber,
		Sender:            w.msgHeaders.Sender,
		Receiver:          w.msgHeaders.Receiver,
		PreviousHash:      w.lastHash,
		Data:              string(buf),
		EndOfMessage:      endOfMsg,
		EndOfStream:       w.msgHeaders.EndOfStream,
		EndOfConversation: w.msgHeaders.EndOfConversation,
	}

	newHash := common.ComputeChunkHash(w.lastHash, common.MakeHashableChunk(chunk))
	chunk.HashSoFar = newHash

	err := w.output.WriteChunk(chunk)
	if err != nil {
		return err
	}

	w.lastChunkNumber = chunkNumber
	w.lastHash = newHash

	return nil
}
