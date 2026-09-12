package replaytests

import (
	"context"
	"iter"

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
		if int(minSequenceNumber) > len(chunks) {
			return nil, nil
		}

		offset := max(int(minSequenceNumber)-1, 0)

	outerLoop:
		for i := range chunks[offset:] {
			chunk := &chunks[offset+i]

			if trigger != nil && !trigger.Check(chunk) {
				continue
			}

			foundHash := make(map[types.Slot]bool)
			for j := range chunks {
				otherChunk := &chunks[j]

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

			return new(*chunk), nil
		}

		return nil, nil
	}
}

func MakeCheckStateQueryFunc(chunks []database.Chunk) broker.CheckStateQueryFunc {
	return func(
		ctx context.Context,
		conversationID types.ConversationID,
		currentHashes map[types.Slot]string,
	) (bool, error) {
		foundMatch := make(map[types.Slot]bool)

		for i := range chunks {
			chunk := &chunks[i]

			if types.ConversationID(chunk.StreamID) != conversationID {
				continue
			}

			hash := currentHashes[chunk.Slot]

			if chunk.HashSoFar == hash {
				foundMatch[chunk.Slot] = true
			}
		}

		for slot, hash := range currentHashes {
			if !foundMatch[slot] && hash != "" {
				return false, nil
			}
		}

		return true, nil
	}
}

func MakeConversationQueryFunc(chunks []database.Chunk) broker.ConversationQueryFunc {
	return func(ctx context.Context, conversationID types.ConversationID) iter.Seq2[*database.Chunk, error] {
		return func(yield func(*database.Chunk, error) bool) {
			for i := range chunks {
				chunk := &chunks[i]

				if types.ConversationID(chunk.StreamID) != conversationID {
					continue
				}

				if !yield(new(*chunk), nil) {
					return
				}
			}
		}
	}
}
