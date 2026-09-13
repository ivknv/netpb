package common

import (
	"github.com/ivknv/netpb/pkg/database"
	"github.com/ivknv/netpb/pkg/types"
)

type chunkListBuilderState struct {
	chunks []database.Chunk

	slotStates map[slotKey]*slotState

	sequenceNumber types.SequenceNumber
	conversationID types.ConversationID
	slot           types.Slot
}

type slotKey struct {
	conversationID types.ConversationID
	slot           types.Slot
}

type slotState struct {
	msgNumber int64
	chunkNumber int64
	sender types.Sender
	receiver types.Receiver
	hasher *ChunkHasher
}

// ChunkListBuilder is a utility for constructing lists of [database.Chunk]
// (playbooks). It automatically manages sequence, message and chunk numbers,
// and computes hashes.
type ChunkListBuilder struct {
	state *chunkListBuilderState
}

// NewChunkListBuilder creates a new [ChunkListBuilder] instance.
func NewChunkListBuilder() ChunkListBuilder {
	return ChunkListBuilder{
		state: &chunkListBuilderState{
			slotStates: make(map[slotKey]*slotState),
			sequenceNumber: 1,
			conversationID: 1,
		},
	}
}

// ConversationID sets the current conversation ID.
func (b ChunkListBuilder) ConversationID(conversationID types.ConversationID) ChunkListBuilder {
	b.state.conversationID = conversationID
	return b
}

// Slot sets the current slot number.
func (b ChunkListBuilder) Slot(slot types.Slot) ChunkListBuilder {
	b.state.slot = slot
	return b
}

// From sets the sender field for the current stream.
func (b ChunkListBuilder) From(sender types.Sender) ChunkListBuilder {
	state := b.getOrMakeSlotState()
	state.sender = sender

	return b
}

// To sets the receiver field for the current stream.
func (b ChunkListBuilder) To(receiver types.Receiver) ChunkListBuilder {
	state := b.getOrMakeSlotState()
	state.receiver = receiver

	return b
}

// EndOfStream marks the end of stream by adding a special empty chunk at the end.
func (b ChunkListBuilder) EndOfStream() ChunkListBuilder {
	state := b.getOrMakeSlotState()

	hashableChunk := HashableChunk{
		Slot:         b.state.slot,
		Data:         "",
		Sender:       state.sender,
		Receiver:     state.receiver,
		EndOfMessage: true,
	}

	previousHash := state.hasher.HexSum()
	state.hasher.Write(hashableChunk)

	b.state.chunks = append(b.state.chunks, database.Chunk{
		SequenceNumber:    b.state.sequenceNumber,
		StreamID:          types.StreamID(b.state.conversationID),
		Slot:              hashableChunk.Slot,
		MsgNumber:         state.msgNumber,
		ChunkNumber:       0,
		Data:              "",
		HashSoFar:         state.hasher.HexSum(),
		PreviousHash:      previousHash,
		Sender:            hashableChunk.Sender,
		Receiver:          hashableChunk.Receiver,
		EndOfMessage:      true,
		EndOfStream:       true,
	})

	b.state.sequenceNumber++
	return b
}

// EndOfConversation marks the last chunk as end of conversation.
func (b ChunkListBuilder) EndOfConversation() ChunkListBuilder {
	b.state.chunks[len(b.state.chunks) - 1].EndOfConversation = true
	return b
}

// Chunk adds a chunk of data to the list as part of the current conversation
// and stream slot. endOfMessage specifies whether this chunk is the end of the
// current message.
func (b ChunkListBuilder) Chunk(data string, endOfMessage bool) ChunkListBuilder {
	state := b.getOrMakeSlotState()

	hashableChunk := HashableChunk{
		Slot:         b.state.slot,
		Data:         data,
		Sender:       state.sender,
		Receiver:     state.receiver,
		EndOfMessage: endOfMessage,
	}

	previousHash := state.hasher.HexSum()
	state.hasher.Write(hashableChunk)

	b.state.chunks = append(b.state.chunks, database.Chunk{
		SequenceNumber:    b.state.sequenceNumber,
		StreamID:          types.StreamID(b.state.conversationID),
		Slot:              hashableChunk.Slot,
		MsgNumber:         state.msgNumber,
		ChunkNumber:       state.chunkNumber,
		Data:              hashableChunk.Data,
		HashSoFar:         state.hasher.HexSum(),
		PreviousHash:      previousHash,
		Sender:            hashableChunk.Sender,
		Receiver:          hashableChunk.Receiver,
		EndOfMessage:      endOfMessage,
	})

	if endOfMessage {
		state.msgNumber++
		state.chunkNumber = 0
	} else {
		state.chunkNumber++
	}

	b.state.sequenceNumber++

	return b
}

// List returns the underlying list of chunks that was constructed by the
// builder.
func (b ChunkListBuilder) List() []database.Chunk {
	return b.state.chunks
}

func (b ChunkListBuilder) getOrMakeSlotState() *slotState {
	k := slotKey{conversationID: b.state.conversationID, slot: b.state.slot}
	state, ok := b.state.slotStates[k]
	if !ok {
		state = &slotState{hasher: NewChunkHasher()}
		b.state.slotStates[k] = state
	}

	return state
}
