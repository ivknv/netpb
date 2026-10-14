package playbookstore

import (
	"context"

	"github.com/ivknv/netpb/pkg/types"
)

// RecordOutput is an interface used by [RecordSession] as an output for writing
// recorded chunks.
type RecordOutput interface {
	// WriteChunk records a single chunk. If the context is canceled, the call
	// may fail and return the context error.
	WriteChunk(ctx context.Context, chunk types.Chunk) error

	// ChunkSize returns the chunk size required by the output.
	ChunkSize() int

	// Save commits the written data.
	Save() error

	// Close closes the output. May discard unsaved data.
	Close() error
}
