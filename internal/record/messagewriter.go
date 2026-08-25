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
	hasher          *common.ChunkHasher
	lastChunkNumber int64

	accumulator *common.ChunkAccumulator
}

// Create a new [MessageWriter] instance.
// output is an instance of [MessageWriterOutput] that determines how the chunks
// are actually written,
// headers specifies message metadata,
// chunkSize specifies the maximum chunk size
func NewMessageWriter(
	output MessageWriterOutput,
	hasher *common.ChunkHasher,
	headers MessageHeaders,
	chunkSize int,
) *MessageWriter {
	w := MessageWriter{
		output:          output,
		chunkSize:       chunkSize,
		msgHeaders:      headers,
		hasher:          hasher,
		lastChunkNumber: -1,
	}
	w.accumulator = common.NewChunkAccumulator(chunkSize, w.flush)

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
		if err := w.accumulator.Finalize(); err != nil {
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

	return w.accumulator.Write(dataChunk)
}

func (w *MessageWriter) flush(buf []byte, endOfMsg bool) error {
	if len(buf) > w.chunkSize || (len(buf) < w.chunkSize && !endOfMsg) {
		panic(errors.New("invalid chunk size in MessageWriter.flush()"))
	}

	chunkNumber := w.lastChunkNumber + 1

	chunk := database.Chunk{
		StreamID:     w.msgHeaders.StreamID,
		Slot:         w.msgHeaders.Slot,
		MsgID:        w.msgHeaders.MsgID,
		ChunkNumber:  chunkNumber,
		Sender:       w.msgHeaders.Sender,
		Receiver:     w.msgHeaders.Receiver,
		Data:         string(buf),
		EndOfMessage: endOfMsg,
		MsgNumber:    w.msgHeaders.MsgNumber,
	}

	w.hasher.Write(common.HashableChunk{
		Slot:         chunk.Slot,
		Sender:       chunk.Sender,
		Receiver:     chunk.Receiver,
		Data:         chunk.Data,
		EndOfMessage: chunk.EndOfMessage,
	})

	chunk.HashSoFar = w.hasher.HexSum()

	err := w.output.WriteChunk(chunk)
	if err != nil {
		return err
	}

	w.lastChunkNumber = chunkNumber

	return nil
}
