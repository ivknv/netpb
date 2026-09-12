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

// SwapRoutes swaps the routes for the two replay IDs. Both must be already
// present in the routing tables.
func (r ConversationRouter) SwapRoutes(replayID1 types.ConversationReplayID, replayID2 types.ConversationReplayID) {
	if replayID1 == 0 {
		panic(errors.New("replayID1 is 0"))
	}

	if replayID2 == 0 {
		panic(errors.New("replayID2 is 0"))
	}

	conversationID1 := r.GetConversationID(replayID1)
	conversationID2 := r.GetConversationID(replayID2)

	if conversationID1 == 0 {
		panic(errors.New("conversationID1 is 0"))
	}

	if conversationID2 == 0 {
		panic(errors.New("conversationID2 is 0"))
	}

	r.routingTable[conversationID1] = replayID2
	r.routingTable[conversationID2] = replayID1
	r.reverseRoutingTable[replayID1] = conversationID2
	r.reverseRoutingTable[replayID2] = conversationID1
}

// DeleteRoute deletes the route for the specified replay ID.
func (r ConversationRouter) DeleteRoute(replayID types.ConversationReplayID) {
	delete(r.routingTable, r.GetConversationID(replayID))
	delete(r.reverseRoutingTable, replayID)
}
