package common

// Callback for [ChunkAccumulatorCallback]. eof specifies if this is the last
// chunk in the stream.
type ChunkAccumulatorCallback func(chunk []byte, eof bool) error

// ChunkAccumulator accumulates bytes into chunks of fixed size.
type ChunkAccumulator struct {
	currentChunk []byte
	chunkSize int

	callback ChunkAccumulatorCallback
}

// NewChunkAccumulator creates a new chunk accumulator instance. chunkSize is
// the minimum chunk size to accumulate bytes into. callback is the function that
// will be called every time when a chunk is accumulated.
func NewChunkAccumulator(chunkSize int, callback ChunkAccumulatorCallback) *ChunkAccumulator {
	return &ChunkAccumulator{chunkSize: chunkSize, callback: callback}
}

// Write accumulates bytes into a chunk and calls the callback function when
// enough data is accumulated (with eof=false). If the callback returns an
// error, it's propagated.
func (c *ChunkAccumulator) Write(buf []byte) (int, error) {
	offset := 0

	for len(buf) > 0 {
		n := min(len(buf), c.chunkSize - len(c.currentChunk))
		c.currentChunk = append(c.currentChunk, buf[:n]...)
		buf = buf[n:]
		offset += n

		if len(c.currentChunk) >= c.chunkSize && len(buf) > 0 {
			err := c.callback(c.currentChunk, false)
			c.currentChunk = nil
			
			if err != nil {
				return offset, err
			}
		}
	}

	return offset, nil
}

// Finalize flushes the current buffered data to the callback even if it's
// smaller than the configured chunk size (with eof=true). If the callback
// returns an error, it's propagated.
func (c *ChunkAccumulator) Finalize() error {
	err := c.callback(c.currentChunk, true)
	c.currentChunk = nil

	return err
}

// CurrentChunk returns the currently buffered chunk
func (c *ChunkAccumulator) CurrentChunk() []byte {
	return c.currentChunk
}
