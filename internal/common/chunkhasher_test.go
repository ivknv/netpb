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
func makeStream(sender types.Sender, receiver types.Receiver, segments []streamSegment) []HashableChunk {
	chunks := make([]HashableChunk, 0, len(segments))
	for _, seg := range segments {
		chunks = append(chunks, HashableChunk{
			Sender:       sender,
			Receiver:     receiver,
			Data:         seg.data,
			EndOfMessage: seg.endOfMessage,
		})
	}
	return chunks
}

func TestChunkHasherIdenticalStreams(t *testing.T) {
	segments := []streamSegment{
		{"1234", false},
		{"5678", false},
		{"this", false},
		{"is d", false},
		{"ata", true},
	}

	stream := makeStream("client", "server", segments)

	if !bytes.Equal(hashChunks(stream), hashChunks(stream)) {
		t.Errorf("identical streams produced different hashes")
	}
}

func TestChunkHasherDivergingStreamsSharedPrefix(t *testing.T) {
	prefixSegments := []streamSegment{
		{"hello ", false},
		{"world,", false},
		{"shared", false},
	}
	prefix := makeStream("client", "server", prefixSegments)

	// Two streams sharing the prefix but diverging on the final chunk.
	tailA := []streamSegment{{"123456", true}}
	tailB := []streamSegment{{"567890", true}}

	streamA := append(makeStream("client", "server", prefixSegments), makeStream("client", "server", tailA)...)
	streamB := append(makeStream("client", "server", prefixSegments), makeStream("client", "server", tailB)...)

	// The shared prefix must hash identically.
	if !bytes.Equal(hashChunks(prefix), hashChunks(prefix)) {
		t.Errorf("shared prefix produced different hashes")
	}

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

	base := makeStream("client", "server", segments)
	baseHash := hashChunks(base)

	mutations := []HashableChunk{
		{Sender: "server", Receiver: "server", Data: "final data", EndOfMessage: true},
		{Sender: "client", Receiver: "client", Data: "final data", EndOfMessage: true},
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
