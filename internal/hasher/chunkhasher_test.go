package hasher

import (
	"bytes"
	"testing"

	"github.com/ivknv/netpb/pkg/database"
)

func hashChunks(chunks []database.Chunk) []byte {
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
func makeStream(sender, receiver string, segments []streamSegment) []database.Chunk {
	chunks := make([]database.Chunk, 0, len(segments))
	for i, seg := range segments {
		chunks = append(chunks, database.Chunk{
			StreamID:     1,
			MsgID:        1,
			ChunkNumber:  int64(i),
			Sender:       sender,
			Receiver:     receiver,
			Data:         []byte(seg.data),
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

	mutations := []database.Chunk{
		{Sender: "server", Receiver: "server", Data: []byte("final data"), EndOfMessage: true},
		{Sender: "client", Receiver: "client", Data: []byte("final data"), EndOfMessage: true},
		{Sender: "client", Receiver: "server", ChunkNumber: 3, Data: []byte("final data"), EndOfMessage: false},
	}

	for i, mutated := range mutations {
		// Replace only the final chunk's metadata; data stays byte-identical.
		mutatedStream := make([]database.Chunk, len(base))
		copy(mutatedStream, base)
		mutatedStream[len(mutatedStream)-1] = mutated

		if bytes.Equal(baseHash, hashChunks(mutatedStream)) {
			t.Errorf("mutation %d (identical data, different metadata) produced identical hash", i)
		}
	}
}
