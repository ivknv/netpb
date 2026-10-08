package record

import "github.com/ivknv/netpb/pkg/types"

// [MessageHeaders] identifies a message within a stream for recording.
type MessageHeaders struct {
	ConversationID    types.ConversationID // ID of the associated conversation
	Slot              types.Slot           // Slot number of the stream
	Sender            types.Sender         // String that identifies the sender peer of this message
	Receiver          types.Receiver       // String that identifies the receiver peer of this message
	MsgNumber         int64                // Index of the message within the stream
	EndOfStream       bool                 // Flag that marks the message as end of stream
	EndOfConversation bool                 // Flag that marks the message as end of conversation
}
