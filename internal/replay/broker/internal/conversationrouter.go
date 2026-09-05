package internal

import (
	"errors"

	"github.com/ivknv/netpb/pkg/types"
)

// ConversationRouter is part of the [ChunkBroker] that is responsible for
// routing chunks to the appropriate replay IDs based on chunk's conversation
// IDs.
type ConversationRouter struct {
	routingTable        map[types.ConversationID]types.ConversationReplayID
	reverseRoutingTable map[types.ConversationReplayID]types.ConversationID
}

// NewConversationRouter creates a new [ConversationRouter] instance
func NewConversationRouter() ConversationRouter {
	return ConversationRouter{
		routingTable:        make(map[types.ConversationID]types.ConversationReplayID),
		reverseRoutingTable: make(map[types.ConversationReplayID]types.ConversationID),
	}
}

// GetReplayID returns a replay ID that is assigned to the provided conversation ID.
// If there is no associated replay ID, returns 0.
func (r ConversationRouter) GetReplayID(conversationID types.ConversationID) types.ConversationReplayID {
	return r.routingTable[conversationID]
}

// GetConversationID returns a conversation ID that is assigned to the provided
// replay ID. If there is no associated conversation ID, returns 0.
func (r ConversationRouter) GetConversationID(replayID types.ConversationReplayID) types.ConversationID {
	return r.reverseRoutingTable[replayID]
}

// SetRoute associates the provided replay and conversation IDs with each other.
// Previous association is erased first (to maintain one-to-one mapping).
// replay and conversation IDs must not be 0.
func (r ConversationRouter) SetRoute(replayID types.ConversationReplayID, conversationID types.ConversationID) {
	if replayID == 0 {
		panic(errors.New("replayID is 0"))
	}

	if conversationID == 0 {
		panic(errors.New("conversationID is 0"))
	}

	delete(r.routingTable, r.GetConversationID(replayID))
	r.routingTable[conversationID] = replayID
	r.reverseRoutingTable[replayID] = conversationID
}

// DeleteRoute deletes the route for the specified replay ID.
func (r ConversationRouter) DeleteRoute(replayID types.ConversationReplayID) {
	delete(r.routingTable, r.GetConversationID(replayID))
	delete(r.reverseRoutingTable, replayID)
}
