package replay

import (
	"context"
	"iter"

	"github.com/ivknv/netpb/internal/replay/broker"
	"github.com/ivknv/netpb/pkg/database"
	"github.com/ivknv/netpb/pkg/types"
)

// ReplayInput is a playbook input used by [ReplaySession].
type ReplayInput interface {
	// ChunkSize returns the chunk size used by the playbook.
	ChunkSize() int

	// GetFinalSequenceNumber returns the final (maximum) sequence number in
	// the playbook. If there are no chunks at all, returns 0. Context
	// cancellation may interrupt the query.
	GetFinalSequenceNumber(ctx context.Context) (types.SequenceNumber, error)

	// GetAllChunks reads all the chunks from the playbook in sequence order.
	// Context cancellation may interrupt the iterator and yield an error.
	GetAllChunks(ctx context.Context) iter.Seq2[*database.Chunk, error]

	// QueryChunk checks if the chunk matching the
	// current conversation state and subscription trigger exists in the database.
	// It must return the matching chunk if it exists or nil otherwise.
	//
	// currentHashes is a map of current stream hashes for each slot at the moment
	// of the query. minSequenceNumber is the minimum acceptable sequence number for
	// the matching chunk.
	//
	// Context cancellation may interrupt the query.
	QueryChunk(
		ctx context.Context,
		currentHashes map[types.Slot]string,
		minSequenceNumber types.SequenceNumber,
		trigger broker.SubscriptionTrigger,
	) (*database.Chunk, error)

	// QueryConversation reads the conversation chunks from the database up
	// until it hits the end of conversation. Context cancellation may
	// interrupt the iterator and yield an error.
	QueryConversation(
		ctx context.Context,
		conversationID types.ConversationID,
	) iter.Seq2[*database.Chunk, error]

	// CheckConversationState checks if a conversation with the given ID is
	// compatible with the current state. If the conversation matches the
	// state, returns true (and false otherwise).
	//
	// currentHashes is a map of current stream hashes for each slot at the moment
	// of the query, which represents the current conversation replay state that
	// must be matched.
	CheckConversationState(
		ctx context.Context,
		conversationID types.ConversationID,
		currentHashes map[types.Slot]string,
	) (bool, error)

	// Close closes the playbook input instance.
	Close() error
}
