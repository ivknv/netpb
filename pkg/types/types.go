package types

// Record session ID
type RecordSessionID int64

// Replay session ID
type ReplaySessionID int64

// Stream ID
type StreamID int64

// Conversation ID
type ConversationID int64

// Conversation replay ID, used during replay, does not directly correspond to [ConversationID]
type ConversationReplayID int64

// Stream's slot number within a conversation
type Slot int64

// Stream replay ID, used during replay, does not directly correspond to [StreamID]
type StreamReplayID int64

// Chunk sequence number
type SequenceNumber int64

// Message ID
type MessageID int64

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
