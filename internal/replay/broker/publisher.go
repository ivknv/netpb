package broker

import (
	"context"

	"github.com/ivknv/netpb/pkg/database"
)

// Publisher is a minimal broker handle that allows only to send chunks. No
// more than one instance must be active at one time.
type Publisher struct {
	broker *ChunkBroker
}

// PublishChunk delivers the chunk to the appropriate subscriber. This method
// blocks until either the chunk is delivered or the context is canceled. If
// there are no subscribers for the chunk, the method will wait until there's
// at least one. If unsuccessful, returns the error.
//
// Possible error codes:
//   - [ErrUndeliverable]: it's definitely not possible to deliver the chunk.
//   - [ErrInvalidState]: broker is in an invalid state, possibly due to invalid
//     or inconsistent chunks
//   - context errors: on context cancellation
//
// Context cancellation interrupts the method without breaking the internal
// state. If an error is returned, the chunk has not been sent, but no
// subscription was consumed either.
func (p *Publisher) PublishChunk(ctx context.Context, chunk database.Chunk) error {
	return p.broker.publishChunk(ctx, chunk)
}
