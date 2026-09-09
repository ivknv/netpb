package replaytests

import (
	"context"

	"github.com/ivknv/netpb/internal/replay/broker"
	"github.com/ivknv/netpb/pkg/database"
	"github.com/ivknv/netpb/pkg/types"
)

func MakeChunkQueryFunc(chunks []database.Chunk) broker.ChunkQueryFunc {
	return func(
		ctx context.Context,
		currentHashes map[types.Slot]string,
		minSequenceNumber types.SequenceNumber,
		trigger *broker.SubscriptionTrigger,
	) (*database.Chunk, error) {
	outerLoop:
		for _, chunk := range chunks {
			if trigger != nil && !trigger.Check(&chunk) {
				continue
			}

			if chunk.SequenceNumber < minSequenceNumber {
				continue
			}

			foundHash := make(map[types.Slot]bool)
			for _, otherChunk := range chunks {
				if otherChunk.StreamID != chunk.StreamID {
					continue
				}

				hash := currentHashes[otherChunk.Slot]
				if otherChunk.HashSoFar == hash {
					foundHash[otherChunk.Slot] = true
				}
			}

			for slot, hash := range currentHashes {
				if !foundHash[slot] && hash != "" {
					continue outerLoop
				}
			}

			return new(chunk), nil
		}

		return nil, nil
	}
}

func MakeConversationQueryFunc(chunks []database.Chunk) broker.ConversationQueryFunc {
	return func(
		ctx context.Context,
		conversationID types.ConversationID,
		sentinelSequenceNumber types.SequenceNumber,
	) <-chan database.ChunkOrError {
		ch := make(chan database.ChunkOrError)

		go func() {
			defer close(ch)

			for _, chunk := range chunks {
				if types.ConversationID(chunk.StreamID) != conversationID {
					continue
				}

				if chunk.SequenceNumber >= sentinelSequenceNumber {
					break
				}

				select {
				case ch <- database.ChunkOrError{Chunk: new(chunk)}:
				case <-ctx.Done():
					return
				}
			}
		}()

		return ch
	}
}
