package playbookgenerator

import (
	"errors"
	"fmt"
	"iter"
	rand "math/rand/v2"
	"slices"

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
		panic(errors.New("StreamSpec.MaxMsgLength cannot be less than StreamSpec.MinMsgLength"))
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

type HalfDuplexPlaybookSpec struct {
	ChunkSize         int
	ConversationCount int

	MinMsgCount int
	MaxMsgCount int

	MinMsgLength int
	MaxMsgLength int

	MinSlot int
	MaxSlot int

	MixStreams bool
	PeerCount  int
	Charset    string

	CloneCount int
	MutationChance float32
	MaxMutations int
}

func GenerateHalfDuplexPlaybook(rng *rand.Rand, spec HalfDuplexPlaybookSpec) []database.Chunk {
	if spec.PeerCount < 2 {
		panic(errors.New("HalfDuplexPlaybookSpec.Peers must contain at least 2 elements"))
	}

	if spec.ConversationCount <= 0 {
		panic(errors.New("HalfDuplexPlaybookSpec.ConversationCount must be positive"))
	}

	if spec.MinSlot < 0 {
		panic(errors.New("HalfDuplexPlaybookSpec.MinSlot cannot be negative"))
	}

	if spec.MaxSlot < spec.MinSlot {
		panic(errors.New("HalfDuplexPlaybookSpec.MaxSlot cannot be less than MinSlot"))
	}

	if spec.CloneCount < 0 {
		panic(errors.New("HalfDuplexPlaybookSpec.CloneCount cannot be negative"))
	}

	if spec.MutationChance < 0.0 || spec.MutationChance > 1.0 {
		panic(errors.New("HalfDuplexPlaybookSpec.MutationChange must be in range [0.0; 1.0]"))
	}

	if spec.MaxMutations < 0 {
		panic(errors.New("HalfDuplexPlaybookSpec.MaxMutations cannot be negative"))
	}

	streams := make([][]database.Chunk, spec.ConversationCount)

	for i := range spec.ConversationCount {
		slot := types.Slot(spec.MinSlot + rng.IntN(spec.MaxSlot-spec.MinSlot+1))
		msgCount := spec.MinMsgCount + rng.IntN(spec.MaxMsgCount-spec.MinMsgCount+1)

		var peer1 int
		var peer2 int

		peer1 = rng.IntN(spec.PeerCount+1) + 1
		for {
			peer2 = rng.IntN(spec.PeerCount+1) + 1
			if peer2 != peer1 {
				break
			}
		}

		streamSpec := StreamSpec{
			ChunkSize:          spec.ChunkSize,
			MsgCount:           msgCount,
			MinMsgLength:       spec.MinMsgLength,
			MaxMsgLength:       spec.MaxMsgLength,
			Slot:               slot,
			Peer1:              types.PeerName(fmt.Sprintf("peer%d", peer1)),
			Peer2:              types.PeerName(fmt.Sprintf("peer%d", peer2)),
			ArbitraryDirection: true,
			Charset:            spec.Charset,
		}

		func() {
			next, stop := iter.Pull(GenerateStream(rng, streamSpec))
			defer stop()

			var lastChunk database.Chunk
			var lastChunkValid bool

			for {
				currentChunk, ok := next()

				if lastChunkValid {
					lastChunk.StreamID = types.StreamID(i + 1)
					lastChunk.EndOfConversation = !ok
					streams[i] = append(streams[i], lastChunk)
				}

				if !ok {
					return
				}

				lastChunk = currentChunk
				lastChunkValid = true
			}
		}()
	}

	for range spec.CloneCount {
		stream := streams[rng.IntN(len(streams))]
		streamClone := slices.Clone(stream)

		for i := range streamClone {
			streamClone[i].StreamID = types.StreamID(len(streams) + 1)
		}

		mutationCount := 0
		for range spec.MaxMutations {
			if rng.Float32() < spec.MutationChance {
				choice := rng.Int() % 3

				switch choice {
				case 0:
					RegenerateRandomChunk(rng, spec.Charset, streamClone)
				case 1:
					streamClone = AddRandomMessage(rng, spec.Charset, spec.ChunkSize, streamClone)
				case 2:
					SwapRandomMessageDirection(rng, streamClone)
				}

				mutationCount++
			} else {
				break
			}
		}

		if mutationCount > 0 {
			RepairStreamCounters(streamClone)
		}

		streams = append(streams, streamClone)
	}

	if spec.MixStreams {
		return ConcatenateStreamsRandomly(rng, streams)
	}

	return ConcatenateStreamsSequentially(streams)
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

func AddRandomMessage(rng *rand.Rand, charset string, chunkSize int, chunks []database.Chunk) []database.Chunk {
	if len(chunks) == 0 {
		return chunks
	}

	pos := rng.IntN(len(chunks))
	tmpl := chunks[pos]

	buf := make([]byte, 1+rng.IntN(chunkSize))
	for i := range buf {
		buf[i] = charset[rng.IntN(len(charset))]
	}
	newChunk := database.Chunk{
		Slot:         tmpl.Slot,
		StreamID:     tmpl.StreamID,
		Sender:       tmpl.Sender,
		Receiver:     tmpl.Receiver,
		Data:         string(buf),
		ChunkNumber:  0,
		EndOfMessage: true,
	}
	return slices.Insert(chunks, pos, newChunk)
}

func SwapRandomMessageDirection(rng *rand.Rand, chunks []database.Chunk) {
	if len(chunks) == 0 {
		return
	}

	idx := rng.IntN(len(chunks))

	for chunks[idx].ChunkNumber > 0 {
		idx--
	}

	for {
		chunk := &chunks[idx]
		chunk.Sender, chunk.Receiver = types.Sender(chunk.Receiver), types.Receiver(chunk.Sender)

		if chunks[idx].EndOfMessage {
			break
		}

		idx++
	}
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

func ConcatenateStreamsRandomly(rng *rand.Rand, streams [][]database.Chunk) []database.Chunk {
	result := []database.Chunk{}
	remainingStreams := make([][]database.Chunk, len(streams))

	for i, stream := range streams {
		remainingStreams[i] = stream
	}

	for len(remainingStreams) != 0 {
		n := rng.IntN(len(remainingStreams))
		stream := remainingStreams[n]

		if len(stream) == 0 {
			remainingStreams = slices.Delete(remainingStreams, n, n+1)
			continue
		}

		result = append(result, stream[0])
		remainingStreams[n] = stream[1:]
	}

	return result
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

	for i := range chunks {
		chunk := &chunks[i]

		k := hasherKey{
			ConversationID: types.ConversationID(chunk.StreamID),
			Slot:           chunk.Slot,
		}
		hasher, ok := hashers[k]
		if !ok {
			hasher = common.NewChunkHasher()
			hashers[k] = hasher
		}

		prevHash := hasher.HexSum()
		hasher.Write(common.HashableChunk{
			Slot:         chunk.Slot,
			Sender:       chunk.Sender,
			Receiver:     chunk.Receiver,
			Data:         chunk.Data,
			EndOfMessage: chunk.EndOfMessage,
		})

		chunk.SequenceNumber = types.SequenceNumber(i + 1)
		chunk.PreviousHash = prevHash
		chunk.HashSoFar = hasher.HexSum()
	}
}
