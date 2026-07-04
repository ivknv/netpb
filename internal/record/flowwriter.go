package record

import (
	"bytes"
	"encoding/hex"
	"errors"

	"github.com/zeebo/xxh3"

	"github.com/ivknv/netpb/pkg/database"
)

type FlowWriterOutput interface {
	// Write a chunk (e.g. to a database). Chunk's sequence number should be
	// automatically assigned by this method.
	WriteChunk(chunk database.Chunk) error

	// Close the output
	Close() error
}

// [FlowWriter] provides an [io.Writer]-like interface for writing chunks into
// a session database as a single flow. Written data is automatically merged
// into chunks of fixed size.
type FlowWriter struct {
	output          FlowWriterOutput
	chunkSize       int
	flowHeaders     FlowHeaders
	buffer          *bytes.Buffer
	hasher          *xxh3.Hasher128
	lastChunkNumber int64
}

// Create a new [FlowWriter] instance.
// output is an instance of [FlowWriterOutput] that determines how the chunks
// are actually written,
// headers specifies flow metadata,
// chunkSize specifies the maximum chunk size
func NewFlowWriter(output FlowWriterOutput, headers FlowHeaders, chunkSize int) *FlowWriter {
	return &FlowWriter{
		output:          output,
		chunkSize:       chunkSize,
		flowHeaders:     headers,
		buffer:          bytes.NewBuffer(make([]byte, 0)),
		hasher:          xxh3.New128(),
		lastChunkNumber: -1,
	}
}

// Flush the buffer and close the writer.
func (w *FlowWriter) Close() error {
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
func (w *FlowWriter) Flush() error {
	if w.buffer.Len() > 0 || w.lastChunkNumber < 0 {
		if err := w.flush(true); err != nil {
			return err
		}
	}

	return nil
}

// Write chunks into the database. Data is accumulated in an
// internal buffer. If after writing, buffer's size exceeds configured chunk
// size, the chunk is appended to the database.
func (w *FlowWriter) Write(dataChunk []byte) (n int, err error) {
	if w.output == nil {
		return 0, errors.New("FlowWriter is not open")
	}

	offset := 0

	for offset < len(dataChunk) {
		remaining := max(w.chunkSize-w.buffer.Len(), 0)
		currentSlice := dataChunk[offset:min(len(dataChunk), offset+remaining)]

		n, err = w.buffer.Write(currentSlice)
		if err != nil {
			return offset, err
		}

		_, _ = w.hasher.Write(currentSlice)
		offset += n

		if w.buffer.Len() >= w.chunkSize && offset < len(dataChunk) {
			if err := w.flush(false); err != nil {
				return offset, err
			}
		}
	}

	return offset, err
}

func (w *FlowWriter) flush(final bool) error {
	if w.buffer.Len() > w.chunkSize || (w.buffer.Len() < w.chunkSize && !final) {
		panic(errors.New("invalid chunk size in FlowWriter.flush()"))
	}

	chunkNumber := w.lastChunkNumber + 1

	hash := w.hasher.Sum128().Bytes()
	info := w.flowHeaders.Info

	// Store info only for the first chunk
	if chunkNumber != 0 {
		info = ""
	}

	err := w.output.WriteChunk(database.Chunk{
		ConversationID:      w.flowHeaders.ConversationID,
		FlowID:              w.flowHeaders.FlowID,
		ChunkNumber:         chunkNumber,
		Sender:              w.flowHeaders.Sender,
		Receiver:            w.flowHeaders.Receiver,
		Data:                w.buffer.Bytes(),
		HashSoFar:           hex.EncodeToString(hash[:]),
		Final:               final,
		StartOfConversation: w.flowHeaders.StartOfConversation,
		Label:               w.flowHeaders.Label,
		Info:                info,
	})
	if err != nil {
		return err
	}

	w.lastChunkNumber = chunkNumber
	w.buffer.Reset()

	return nil
}
