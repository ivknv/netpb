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
		n := c.WriteSingleChunk(buf)
		buf = buf[n:]
		offset += n

		if err := c.Flush(len(buf) > 0); err != nil {
			return offset, err
		}
	}

	return offset, nil
}

// WriteSingleChunk writes at most one chunk of data. Does not trigger the
// callback. Returns the number of written bytes.
func (c *ChunkAccumulator) WriteSingleChunk(buf []byte) int {
	n := min(len(buf), c.Cap() - c.Len())
	c.currentChunk = append(c.currentChunk, buf[:n]...)
	return n
}

// Flush triggers the callback (with eof=false) if the buffer is full and there
// is more data expected (moreToFollow=true).
func (c *ChunkAccumulator) Flush(moreToFollow bool) error {
	if c.IsFull() && moreToFollow {
		err := c.callback(c.currentChunk, false)
		c.currentChunk = nil

		return err
	}

	return nil
}

// Finalize flushes the current buffered data to the callback even if it's
// smaller than the configured chunk size (with eof=true). If the callback
// returns an error, it's propagated.
func (c *ChunkAccumulator) Finalize() error {
	err := c.callback(c.currentChunk, true)
	c.currentChunk = nil

	return err
}

// CurrentChunk returns the currently buffered chunk.
func (c *ChunkAccumulator) CurrentChunk() []byte {
	return c.currentChunk
}

// IsFull returns true if the internal buffer is full, false otherwise.
func (c *ChunkAccumulator) IsFull() bool {
	return c.Len() >= c.Cap()
}

// Cap returns the chunk accumulator's capacity (chunk size).
func (c *ChunkAccumulator) Cap() int {
	return c.chunkSize
}

// Len returns the current length of the internal buffer.
func (c *ChunkAccumulator) Len() int {
	return len(c.currentChunk)
}
