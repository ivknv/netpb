package record

import "github.com/ivknv/netpb/pkg/types"

// [MessageHeaders] identifies a message within a stream for recording.
type MessageHeaders struct {
	StreamID  types.StreamID  // ID of the associated stream
	Slot      types.Slot      // Slot number of the stream
	MsgID     types.MessageID // ID of the message
	Sender    types.Sender    // String that identifies the sender peer of this message
	Receiver  types.Receiver  // String that identifies the receiver peer of this message
	MsgNumber int64           // Index of the message within the stream
}
