package record

// [MessageHeaders] identifies a message within a conversation for recording.
type MessageHeaders struct {
	ConversationID int64  // ID of the associated conversation
	MsgID          int64  // ID of the message
	Sender         string // String that identifies the sender peer of this message
	Receiver       string // String that identifies the receiver peer of this message
	MsgNumber      int64  // Index of the message within the conversation
	Label          string // Label for the message
	Info           string // Additional information for the message (stored only for the first chunk)
}
