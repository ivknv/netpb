package common

import (
	"bytes"
	"encoding/binary"
	"encoding/hex"

	"github.com/ivknv/netpb/pkg/types"
	"github.com/zeebo/xxh3"
)

// Hashable chunk data
type HashableChunk struct {
	Sender       types.Sender
	Receiver     types.Receiver
	Data         string
	EndOfMessage bool
}

// [ChunkHasher] hashes chunks, produces a 128-bit hash. The resulting hash can
// be used to compare stream-wide state. If the two hashes match, the states of
// two compared streams are identical.
type ChunkHasher struct {
	hasher *xxh3.Hasher128
	buf    bytes.Buffer
}

// Returns a new chunk hasher.
func NewChunkHasher() *ChunkHasher {
	return &ChunkHasher{hasher: xxh3.New128()}
}

// Write adds more data (chunk) to the running hash.
func (h *ChunkHasher) Write(chunk HashableChunk) {
	// Treat empty chunks as a no-op
	if len(chunk.Data) == 0 && !chunk.EndOfMessage {
		return
	}

	h.writeString(string(chunk.Sender))
	h.writeString(string(chunk.Receiver))
	h.writeString(chunk.Data)
	h.writeBool(chunk.EndOfMessage)
}

// Sum appends the current hash to buf and returns the resulting slice.
// It does not change the underlying hash state.
func (h *ChunkHasher) Sum(buf []byte) []byte {
	return h.hasher.Sum(buf)
}

// HexSum returns the current hash sum as a hex-encoded string. It does not
// change the underlying hash state.
func (h *ChunkHasher) HexSum() string {
	return hex.EncodeToString(h.Sum(nil))
}

func (h *ChunkHasher) writeInt64(x int64) {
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
	h.writeInt64(int64(len(s)))
	_, _ = h.hasher.Write([]byte(s))
}
