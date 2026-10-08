package playbookgenerator

import (
	"errors"
	"fmt"
	"iter"
	"math/rand/v2"

	"github.com/ivknv/netpb/internal/common"
	"github.com/ivknv/netpb/pkg/database"
	"github.com/ivknv/netpb/pkg/types"
)

type MessageSpec struct {
	ChunkSize int
	Length    int
	Sender    types.Sender
	Receiver  types.Receiver
	Charset   string
}

func GenerateMessage(rng *rand.Rand, spec MessageSpec) iter.Seq[database.Chunk] {
	if spec.ChunkSize <= 0 {
		panic(errors.New("MessageSpec.ChunkSize must be positive"))
	}

	if spec.Length <= 0 {
		panic(errors.New("MessageSpec.Length must be positive"))
	}

	if len(spec.Charset) == 0 {
		panic(errors.New("MessageSpec.Charset cannot be empty"))
	}

	if spec.Sender == types.Sender(spec.Receiver) {
		panic(errors.New("MessageSpec.Sender cannot be equal to MessageSpec.Receiver"))
	}

	return func(yield func(database.Chunk) bool) {
		remainingLength := spec.Length
		dataBuf := make([]byte, spec.ChunkSize)

		currentChunk := database.Chunk{Sender: spec.Sender, Receiver: spec.Receiver}

		for remainingLength > 0 {
			currentChunkSize := min(remainingLength, spec.ChunkSize)
			for i := range currentChunkSize {
				dataBuf[i] = spec.Charset[rng.IntN(len(spec.Charset))]
			}

			currentChunk.Data = string(dataBuf[:currentChunkSize])

			remainingLength -= currentChunkSize
			currentChunk.EndOfMessage = remainingLength <= 0

			if !yield(currentChunk) {
				return
			}

			currentChunk.ChunkNumber++
		}
	}
}

type StreamSpec struct {
	ChunkSize    int
	MsgCount     int
	MinMsgLength int
	MaxMsgLength int

	Slot               types.Slot
	Peer1              types.PeerName
	Peer2              types.PeerName
	ArbitraryDirection bool

	Charset string
}

func GenerateStream(rng *rand.Rand, spec StreamSpec) iter.Seq[database.Chunk] {
	if spec.MinMsgLength <= 0 {
		panic(fmt.Errorf("StreamSpec.MinMsgLength=%v must be at least 1", spec.MinMsgLength))
	}

	if spec.MaxMsgLength < spec.MinMsgLength {
		panic(errors.New("StreamSpec.MaxMsgLength cannot be less than MinMsgLength"))
	}

	if spec.Slot < 0 {
		panic(errors.New("StreamSpec.Slot cannot be negative"))
	}

	return func(yield func(database.Chunk) bool) {
		msgSpec := MessageSpec{ChunkSize: spec.ChunkSize, Charset: spec.Charset}

		var lastSender types.Sender
		var lastReceiver types.Receiver

		for msgNumber := range spec.MsgCount {
			msgSpec.Length = spec.MinMsgLength + rng.IntN(spec.MaxMsgLength+1-spec.MinMsgLength)

			if spec.ArbitraryDirection {
				if rng.Int()%2 == 0 {
					msgSpec.Sender = types.Sender(spec.Peer1)
					msgSpec.Receiver = types.Receiver(spec.Peer2)
				} else {
					msgSpec.Sender = types.Sender(spec.Peer2)
					msgSpec.Receiver = types.Receiver(spec.Peer1)
				}
			} else {
				msgSpec.Sender = types.Sender(spec.Peer1)
				msgSpec.Receiver = types.Receiver(spec.Peer2)
			}

			lastSender = msgSpec.Sender
			lastReceiver = msgSpec.Receiver

			for chunk := range GenerateMessage(rng, msgSpec) {
				chunk.Slot = spec.Slot
				chunk.MsgNumber = int64(msgNumber)

				if !yield(chunk) {
					return
				}
			}
		}

		_ = yield(database.Chunk{
			Slot:         spec.Slot,
			Sender:       lastSender,
			Receiver:     lastReceiver,
			MsgNumber:    int64(spec.MsgCount),
			EndOfMessage: true,
			EndOfStream:  true,
		})
	}
}

func RegenerateRandomChunk(rng *rand.Rand, charset string, chunks []database.Chunk) {
	if len(chunks) <= 1 {
		return
	}

	i := rng.IntN(len(chunks) - 1)

	buf := make([]byte, len(chunks[i].Data))
	for j := range len(buf) {
		buf[j] = charset[rng.IntN(len(charset))]
	}

	chunks[i].Data = string(buf)
}

func RepairStreamCounters(stream []database.Chunk) {
	msgNum := int64(0)
	chunkNum := int64(0)

	for i := range stream {
		chunk := &stream[i]
		chunk.MsgNumber = msgNum
		chunk.ChunkNumber = chunkNum

		if chunk.EndOfMessage {
			msgNum++
			chunkNum = 0
		} else {
			chunkNum++
		}
	}
}

func ConcatenateStreamsSequentially(streams [][]database.Chunk) []database.Chunk {
	result := []database.Chunk{}
	for _, stream := range streams {
		for _, chunk := range stream {
			result = append(result, chunk)
		}
	}

	return result
}

func FinalizeChunks(chunks []database.Chunk) {
	type hasherKey struct {
		ConversationID types.ConversationID
		Slot           types.Slot
	}

	hashers := make(map[hasherKey]*common.ChunkHasher)

	conversationIDsOrdered := map[types.ConversationID]types.ConversationID{}
	lastConversationID := types.ConversationID(1)

	for i := range chunks {
		chunk := &chunks[i]

		_, ok := conversationIDsOrdered[chunk.ConversationID]
		if !ok {
			conversationIDsOrdered[chunk.ConversationID] = lastConversationID
			lastConversationID++
		}

		k := hasherKey{
			ConversationID: chunk.ConversationID,
			Slot:           chunk.Slot,
		}
		hasher, ok := hashers[k]
		if !ok {
			hasher = common.NewChunkHasher()
			hashers[k] = hasher
		}

		prevHash := hasher.HexSum()
		hasher.Write(common.MakeHashableChunk(*chunk))

		chunk.SequenceNumber = types.SequenceNumber(i + 1)
		chunk.PreviousHash = prevHash
		chunk.HashSoFar = hasher.HexSum()
	}

	for i := range chunks {
		chunk := &chunks[i]
		chunk.ConversationID = conversationIDsOrdered[chunk.ConversationID]
	}
}
