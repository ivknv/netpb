package hasher

import (
	"bytes"
	"encoding/binary"

	"github.com/ivknv/netpb/pkg/database"
	"github.com/zeebo/xxh3"
)

// [ChunkHasher] hashes chunks, produces a 128-bit hash. The resulting hash can
// be used to compare stream-wide state. If the two hashes match, the states of
// two compared streams are identical.
type ChunkHasher struct {
	hasher *xxh3.Hasher128
	buf bytes.Buffer
}

// Returns a new chunk hasher.
func NewChunkHasher() *ChunkHasher {
	return &ChunkHasher{hasher: xxh3.New128()}
}

// Write adds more data (chunk) to the running hash.
func (h *ChunkHasher) Write(chunk database.Chunk) {
	h.writeString(chunk.Sender)
	h.writeString(chunk.Receiver)
	h.writeInt32(int32(chunk.ChunkNumber))
	h.writeBytes(chunk.Data)
	h.writeBool(chunk.EndOfMessage)
}

// Sum appends the current hash to buf and returns the resulting slice.
// It does not change the underlying hash state.
func (h *ChunkHasher) Sum(buf []byte) []byte {
	return h.hasher.Sum(buf)
}

func (h *ChunkHasher) writeInt32(x int32) {
	binary.Write(&h.buf, binary.LittleEndian, x)
	_, _ = h.hasher.Write(h.buf.Bytes())
	h.buf.Reset()
}

func (h *ChunkHasher) writeBool(b bool) {
	binary.Write(&h.buf, binary.LittleEndian, b)
	_, _ = h.hasher.Write(h.buf.Bytes())
	h.buf.Reset()
}

func (h *ChunkHasher) writeString(s string) {
	h.writeBytes([]byte(s))
}

func (h *ChunkHasher) writeBytes(b []byte) {
	h.writeInt32(int32(len(b)))
	_, _ = h.hasher.Write(b)
}
