package types

// Record session ID
type RecordSessionID int64

// Replay session ID
type ReplaySessionID int64

// Conversation ID
type ConversationID int64

// Conversation replay ID, used during replay, does not directly correspond to [ConversationID]
type ConversationReplayID int64

// Stream's slot number within a conversation
type Slot int64

// Chunk sequence number
type SequenceNumber int64

// Peer name
type PeerName string

// Peer name associated with the server
type ServerRole PeerName

// Peer name associated with the agent
type AgentRole PeerName

// Name of the peer that acts as the sender of a chunk
type Sender PeerName

// Name of the peer that acts as the receiver of a chunk
type Receiver PeerName

// Chunk represents a single fixed-size data unit within a message. Every
// chunk carries a rolling hash of all data up to and including this chunk in
// the stream, enabling chunk matching during replay.
//
// If the chunk has EndOfMessage set to true, it may be shorter than the
// configured chunk size.
type Chunk struct {
	SequenceNumber    SequenceNumber // Monotonically increasing global sequence number
	ConversationID    ConversationID // ID of the associated conversation
	Slot              Slot           // Stream's slot number
	MsgNumber         int64          // Zero-based message index within the stream
	ChunkNumber       int64          // Zero-based index within the message
	Sender            Sender         // String that identifies the sender peer of this chunk/message
	Receiver          Receiver       // String that identifies the receiver peer of this chunk/message
	Data              string         // Data that is carried by the chunk
	HashSoFar         string         // hex-encoded 128-bit rolling hash of all data in the stream up to this chunk
	PreviousHash      string         // Hash of the previous chunk (or empty string if there is no previous chunk)
	EndOfMessage      bool           // True if this is the last chunk in the message
	EndOfStream       bool           // True if this is the last message of the stream (must be set for all chunks in the message)
	EndOfConversation bool           // True if this is the last message of the conversation (must be set for all chunks in the message)
}

// Equal compares two [Chunk] instances for equality. Returns true if all
// fields are equal.
func (c Chunk) Equal(other Chunk) bool {
	return c.SequenceNumber == other.SequenceNumber &&
		c.ConversationID == other.ConversationID &&
		c.Slot == other.Slot &&
		c.ChunkNumber == other.ChunkNumber &&
		c.Sender == other.Sender &&
		c.Receiver == other.Receiver &&
		c.Data == other.Data &&
		c.HashSoFar == other.HashSoFar &&
		c.PreviousHash == other.PreviousHash &&
		c.MsgNumber == other.MsgNumber &&
		c.EndOfMessage == other.EndOfMessage &&
		c.EndOfStream == other.EndOfStream &&
		c.EndOfConversation == other.EndOfConversation
}
