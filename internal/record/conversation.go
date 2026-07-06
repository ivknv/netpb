package record

import (
	"fmt"
	"sync"
)

// Provides an interface to record flows as part of the conversation.
type Conversation struct {
	id        int64
	label     string
	chunkSize int

	session *RecordSession

	mutex       sync.Mutex
	flows       map[int64]*Flow
	currentFlow *Flow
	previousFlow *Flow

	finalized bool
}

// Returns the conversation ID.
func (c *Conversation) ID() int64 {
	return c.id
}

// Starts recording a new flow. If there's an unfinished flow, will fail with
// [ErrUnfinishedFlow].
func (c *Conversation) StartNewFlow(sender string, receiver string, info string) (*Flow, error) {
	c.mutex.Lock()
	defer c.mutex.Unlock()

	if c.finalized {
		return nil, fmt.Errorf("cannot start new flow: %w", ErrConversationIsFinalized)
	}

	if c.currentFlow != nil {
		return nil, fmt.Errorf("cannot start new flow: %w", ErrUnfinishedFlow)
	}

	flowID := c.session.allocateNewFlowID()

	flow := Flow{
		headers: FlowHeaders{
			ConversationID:      c.id,
			FlowID:              flowID,
			Sender:              sender,
			Receiver:            receiver,
			StartOfConversation: false,
			Label:               c.label,
			Info:                info,
		},
		chunkSize:    c.chunkSize,
		session:      c.session,
		conversation: c,
		empty:        true,
	}

	c.flows[flowID] = &flow
	c.currentFlow = &flow

	if c.previousFlow != nil {
		delete(c.flows, c.previousFlow.headers.FlowID)
		c.previousFlow = nil
	}

	return &flow, nil
}

// Closes all active flows.
func (c *Conversation) Close() error {
	c.mutex.Lock()
	defer c.mutex.Unlock()

	var firstErr error

	for flowID, flow := range c.flows {
		if err := flow.closeImpl(); err != nil && firstErr == nil {
			firstErr = err
		}

		delete(c.flows, flowID)
	}

	return firstErr
}

// Get the [Flow] instance for the given flow ID. If there is no such flow,
// returns nil.
func (c *Conversation) GetFlow(flowID int64) *Flow {
	c.mutex.Lock()
	defer c.mutex.Unlock()

	return c.flows[flowID]
}

// Finalize the conversation. After the conversation is finalized it can no
// longer be accessed.
//
// If there's an unfinished flow, will fail with [ErrUnfinishedFlow].
func (c *Conversation) Finalize() error {
	return c.session.finalizeConversation(c);
}

func (c *Conversation) unsetCurrentFlow(flow *Flow) {
	c.mutex.Lock()
	defer c.mutex.Unlock()

	if c.currentFlow == flow {
		c.currentFlow = nil
		c.previousFlow = flow
	}
}
