package record

// [MessageHeaders] identifies a message within a stream for recording.
type MessageHeaders struct {
	StreamID int64  // ID of the associated stream
	MsgID          int64  // ID of the message
	Sender         string // String that identifies the sender peer of this message
	Receiver       string // String that identifies the receiver peer of this message
	MsgNumber      int64  // Index of the message within the stream
	Label          string // Label for the message
	Info           string // Additional information for the message (stored only for the first chunk)
}
