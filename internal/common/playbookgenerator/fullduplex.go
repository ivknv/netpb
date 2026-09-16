package playbookgenerator

import (
	"errors"
	"fmt"
	"iter"
	"math/rand/v2"
	"slices"

	"github.com/ivknv/netpb/pkg/database"
	"github.com/ivknv/netpb/pkg/types"
)

type FullDuplexPlaybookSpec struct {
	ChunkSize         int
	ConversationCount int

	MinMsgCount int
	MaxMsgCount int

	MinMsgLength int
	MaxMsgLength int

	InputSlot types.Slot
	OutputSlot types.Slot

	PeerCount  int
	Charset    string

	CloneCount     int
	MutationChance float32
	MaxMutations   int
}

func GenerateFullDuplexPlaybook(rng *rand.Rand, spec FullDuplexPlaybookSpec) []database.Chunk {
	if spec.PeerCount < 1 {
		panic(errors.New("FullDuplexPlaybookSpec.PeerCount must be at least 1"))
	}

	if spec.ConversationCount <= 0 {
		panic(errors.New("FullDuplexPlaybookSpec.ConversationCount must be positive"))
	}

	if spec.InputSlot < 0 {
		panic(errors.New("FullDuplexPlaybookSpec.InputSlot cannot be negative"))
	}

	if spec.OutputSlot < 0 {
		panic(errors.New("FullDuplexPlaybookSpec.OutputSlot cannot be negative"))
	}

	if spec.CloneCount < 0 {
		panic(errors.New("FullDuplexPlaybookSpec.CloneCount cannot be negative"))
	}

	if spec.MutationChance < 0.0 || spec.MutationChance > 1.0 {
		panic(errors.New("FullDuplexPlaybookSpec.MutationChance must be in range [0.0; 1.0]"))
	}

	if spec.MaxMutations < 0 {
		panic(errors.New("FullDuplexPlaybookSpec.MaxMutations cannot be negative"))
	}

	conversations := make(map[types.Slot][][]database.Chunk)
	conversations[spec.InputSlot] = make([][]database.Chunk, spec.ConversationCount)

	for i := range spec.ConversationCount {
		peer := rng.IntN(spec.PeerCount) + 1
		msgCount := spec.MinMsgCount + rng.IntN(spec.MaxMsgCount-spec.MinMsgCount+1)

		streamSpec := StreamSpec{
			ChunkSize:          spec.ChunkSize,
			MsgCount:           msgCount,
			MinMsgLength:       spec.MinMsgLength,
			MaxMsgLength:       spec.MaxMsgLength,
			Slot:               spec.InputSlot,
			Peer1:              types.PeerName(fmt.Sprintf("peer%d/%d", peer, spec.InputSlot)),
			Peer2:              types.PeerName(fmt.Sprintf("peer%d/%d", peer, spec.OutputSlot)),
			ArbitraryDirection: false,
			Charset:            spec.Charset,
		}

		func() {
			next, stop := iter.Pull(GenerateStream(rng, streamSpec))
			defer stop()

			var lastChunk database.Chunk
			var lastChunkValid bool

			slot := streamSpec.Slot

			for {
				currentChunk, ok := next()

				if lastChunkValid {
					lastChunk.StreamID = types.StreamID(i + 1)
					conversations[slot][i] = append(conversations[slot][i], lastChunk)
				}

				if !ok {
					return
				}

				lastChunk = currentChunk
				lastChunkValid = true
			}
		}()
	}

	conversationCount := spec.ConversationCount
	for range spec.CloneCount {
		conversationIdx := rng.IntN(conversationCount)

		streamClone := slices.Clone(conversations[spec.InputSlot][conversationIdx])

		for i := range streamClone {
			streamClone[i].StreamID = types.StreamID(conversationCount + 1)
		}

		mutationCount := 0
		for range spec.MaxMutations {
			if rng.Float32() < spec.MutationChance {
				choice := rng.Int() % 2

				switch choice {
				case 0:
					RegenerateRandomChunk(rng, spec.Charset, streamClone)
				case 1:
					streamClone = AddRandomMessage(rng, spec.Charset, spec.ChunkSize, streamClone)
				}

				mutationCount++
			} else {
				break
			}
		}

		if mutationCount > 0 {
			RepairStreamCounters(streamClone)
		}

		conversations[spec.InputSlot] = append(conversations[spec.InputSlot], streamClone)
		conversationCount++
	}

	conversations[spec.OutputSlot] = make([][]database.Chunk, conversationCount)
	for i := range conversationCount {
		outputStream := slices.Clone(conversations[spec.InputSlot][i])
		for j := range outputStream {
			chunk := &outputStream[j]
			chunk.Slot = spec.OutputSlot
			chunk.Sender, chunk.Receiver = types.Sender(chunk.Receiver), types.Receiver(chunk.Sender)
			chunk.Data = func() string {
				buf := []byte(chunk.Data)
				slices.Reverse(buf)
				return string(buf)
			}()
		}

		outputStream[len(outputStream) - 1].EndOfConversation = true
		conversations[spec.OutputSlot][i] = outputStream
	}

	allStreams := [][]database.Chunk{}
	for _, slot := range []types.Slot{spec.InputSlot, spec.OutputSlot} {
		for _, stream := range conversations[slot] {
			allStreams = append(allStreams, stream)
		}
	}

	return concatenateFullDuplexStreamsRandomly(rng, spec.InputSlot, allStreams)
}

func concatenateFullDuplexStreamsRandomly(rng *rand.Rand, inputSlot types.Slot, streams [][]database.Chunk) []database.Chunk {
	result := []database.Chunk{}
	remainingStreams := make([][]database.Chunk, len(streams))
	currentMsgNumbers := make(map[types.ConversationID]*int64)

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

		chunk := stream[0]
		currentMsgNumber := currentMsgNumbers[types.ConversationID(chunk.StreamID)]

		if chunk.Slot == inputSlot {
			if chunk.EndOfMessage {
				currentMsgNumbers[types.ConversationID(chunk.StreamID)] = new(chunk.MsgNumber)
			}
		} else if currentMsgNumber == nil || *currentMsgNumber < chunk.MsgNumber {
			continue
		}

		result = append(result, chunk)
		remainingStreams[n] = stream[1:]
	}

	return result
}
