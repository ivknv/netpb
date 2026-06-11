package record

// [FlowHeaders] identifies a flow within a conversation for recording.
type FlowHeaders struct {
	ConversationID      int64  // ID of the associated conversation
	FlowID              int64  // ID of the flow
	Sender              string // String that identifies the sender peer of this flow
	Receiver            string // String that identifies the receiver peer of this flow
	StartOfConversation bool   // True if this flow begins a new conversation
}
