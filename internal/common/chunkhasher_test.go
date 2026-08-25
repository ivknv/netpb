package common

import (
	"bytes"
	"testing"

	"github.com/ivknv/netpb/pkg/types"
)

func hashChunks(chunks []HashableChunk) []byte {
	h := NewChunkHasher()
	for _, c := range chunks {
		h.Write(c)
	}
	return h.Sum(nil)
}

// streamSegment describes a single chunk within a stream: its data and whether
// it ends the message.
type streamSegment struct {
	data         string
	endOfMessage bool
}

// makeStream builds a sequential chunk sequence for a single message. Chunk
// numbers are assigned incrementally starting from zero.
func makeStream(slot types.Slot, sender types.Sender, receiver types.Receiver, segments []streamSegment) []HashableChunk {
	chunks := make([]HashableChunk, 0, len(segments))
	for _, seg := range segments {
		chunks = append(chunks, HashableChunk{
			Slot:         slot,
			Sender:       sender,
			Receiver:     receiver,
			Data:         seg.data,
			EndOfMessage: seg.endOfMessage,
		})
	}
	return chunks
}

func TestChunkHasherDivergingStreamsSharedPrefix(t *testing.T) {
	prefixSegments := []streamSegment{
		{"hello ", false},
		{"world,", false},
		{"shared", false},
	}

	// Two streams sharing the prefix but diverging on the final chunk.
	tailA := []streamSegment{{"123456", true}}
	tailB := []streamSegment{{"567890", true}}

	streamA := append(makeStream(3, "client", "server", prefixSegments), makeStream(3, "client", "server", tailA)...)
	streamB := append(makeStream(3, "client", "server", prefixSegments), makeStream(3, "client", "server", tailB)...)

	// Once the streams diverge, the hashes must differ.
	if bytes.Equal(hashChunks(streamA), hashChunks(streamB)) {
		t.Errorf("diverging streams produced identical hashes")
	}
}

func TestChunkHasherDifferentMetadataChangesHash(t *testing.T) {
	segments := []streamSegment{
		{"chunk one ", false},
		{"chunk two ", false},
		{"chunk three ", false},
		{"final data", true},
	}

	base := makeStream(0, "client", "server", segments)
	baseHash := hashChunks(base)

	mutations := []HashableChunk{
		{Slot: 0, Sender: "server", Receiver: "server", Data: "final data", EndOfMessage: true},
		{Slot: 0, Sender: "client", Receiver: "client", Data: "final data", EndOfMessage: true},
		{Slot: 1, Sender: "client", Receiver: "server", Data: "final data", EndOfMessage: true},
	}

	for i, mutated := range mutations {
		// Replace only the final chunk's metadata; data stays byte-identical.
		mutatedStream := make([]HashableChunk, len(base))
		copy(mutatedStream, base)
		mutatedStream[len(mutatedStream)-1] = mutated

		if bytes.Equal(baseHash, hashChunks(mutatedStream)) {
			t.Errorf("mutation %d (identical data, different metadata) produced identical hash", i)
		}
	}
}

func TestChunkHasherEmptyInitialHash(t *testing.T) {
	hasher := NewChunkHasher()
	initialHash := hasher.HexSum()

	if initialHash != "" {
		t.Fatalf("initial hash must be an empty string, got %v instead", initialHash)
	}
}
