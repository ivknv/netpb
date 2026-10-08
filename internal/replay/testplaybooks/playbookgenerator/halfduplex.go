package playbookgenerator

import (
	"errors"
	"fmt"
	"iter"
	rand "math/rand/v2"
	"slices"

	"github.com/ivknv/netpb/pkg/database"
	"github.com/ivknv/netpb/pkg/types"
)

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

	CloneCount     int
	MutationChance float32
	MaxMutations   int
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
		panic(errors.New("HalfDuplexPlaybookSpec.MutationChance must be in range [0.0; 1.0]"))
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

		peer1 = rng.IntN(spec.PeerCount) + 1
		for {
			peer2 = rng.IntN(spec.PeerCount) + 1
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
					lastChunk.ConversationID = types.ConversationID(i + 1)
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
			streamClone[i].ConversationID = types.ConversationID(len(streams) + 1)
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
		return concatenateHalfDuplexStreamsRandomly(rng, streams)
	}

	return ConcatenateStreamsSequentially(streams)
}

func AddRandomMessage(rng *rand.Rand, charset string, chunkSize int, chunks []database.Chunk) []database.Chunk {
	maxChunkPos := -1
	for i := range len(chunks) {
		if chunks[i].EndOfStream {
			break
		} else {
			maxChunkPos = i
		}
	}
	if maxChunkPos < 0 {
		return chunks
	}

	pos := rng.IntN(maxChunkPos + 1)
	tmpl := chunks[pos]

	for !chunks[pos].EndOfMessage {
		pos++
	}

	buf := make([]byte, rng.IntN(chunkSize+1))
	for i := range buf {
		buf[i] = charset[rng.IntN(len(charset))]
	}
	newChunk := database.Chunk{
		Slot:           tmpl.Slot,
		ConversationID: tmpl.ConversationID,
		Sender:         tmpl.Sender,
		Receiver:       tmpl.Receiver,
		Data:           string(buf),
		ChunkNumber:    0,
		EndOfMessage:   true,
	}
	return slices.Insert(chunks, pos+1, newChunk)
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

func concatenateHalfDuplexStreamsRandomly(rng *rand.Rand, streams [][]database.Chunk) []database.Chunk {
	result := []database.Chunk{}
	remainingStreams := make([][]database.Chunk, len(streams))

	copy(remainingStreams, streams)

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
