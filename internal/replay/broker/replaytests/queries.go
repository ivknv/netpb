package replaytests

import (
	"context"
	"iter"

	"github.com/ivknv/netpb/internal/replay/broker"
	"github.com/ivknv/netpb/pkg/database"
	"github.com/ivknv/netpb/pkg/types"
)

func MakeChunkQueryFunc(chunks []database.Chunk, checkState broker.CheckStateQueryFunc) broker.ChunkQueryFunc {
	hashIndex := make(map[string][]database.Chunk)
	for _, chunk := range chunks {
		hashIndex[chunk.HashSoFar] = append(hashIndex[chunk.HashSoFar], chunk)
	}

	return func(
		ctx context.Context,
		currentHashes map[types.Slot]string,
		minSequenceNumber types.SequenceNumber,
		trigger *broker.SubscriptionTrigger,
	) (*database.Chunk, error) {
		var candidates iter.Seq[*database.Chunk]
		if trigger != nil && trigger.StreamHash != "" {
			candidates = func(yield func(*database.Chunk) bool) {
				bucket := hashIndex[trigger.StreamHash]
				for i := range bucket {
					chunk := &bucket[i]
					if chunk.SequenceNumber < minSequenceNumber {
						continue
					}

					if !yield(chunk) {
						return
					}
				}
			}
		} else {
			candidates = func(yield func(*database.Chunk) bool) {
				if int(minSequenceNumber) > len(chunks) {
					return
				}

				offset := max(int(minSequenceNumber)-1, 0)
				for i := range chunks[offset:] {
					chunk := &chunks[offset+i]

					if trigger != nil && !trigger.Check(chunk) {
						continue
					}

					if !yield(chunk) {
						return
					}
				}
			}
		}

		for chunk := range candidates {
			ok, err := checkState(ctx, types.ConversationID(chunk.StreamID), currentHashes)
			if err != nil {
				return nil, err
			}

			if !ok {
				continue
			}

			return new(*chunk), nil
		}

		return nil, nil
	}
}

func MakeCheckStateQueryFunc(chunks []database.Chunk) broker.CheckStateQueryFunc {
	type key struct {
		id types.ConversationID
		hash string
	}

	index := make(map[key]struct{})
	for i := range chunks {
		chunk := &chunks[i]
		index[key{id: types.ConversationID(chunk.StreamID), hash: chunk.HashSoFar}] = struct{}{}
	}

	return func(
		ctx context.Context,
		conversationID types.ConversationID,
		currentHashes map[types.Slot]string,
	) (bool, error) {
		for _, hash := range currentHashes {
			if hash == "" {
				continue
			}

			_, ok := index[key{id: conversationID, hash: hash}]
			if !ok {
				return false, nil
			}
		}

		return true, nil
	}
}

func MakeConversationQueryFunc(chunks []database.Chunk) broker.ConversationQueryFunc {
	index := make(map[types.ConversationID][]*database.Chunk)
	for i := range chunks {
		chunk := &chunks[i]
		index[types.ConversationID(chunk.StreamID)] = append(index[types.ConversationID(chunk.StreamID)], chunk)
	}

	return func(ctx context.Context, conversationID types.ConversationID) iter.Seq2[*database.Chunk, error] {
		return func(yield func(*database.Chunk, error) bool) {
			for _, chunk := range index[conversationID] {
				if !yield(new(*chunk), nil) {
					return
				}
			}
		}
	}
}
