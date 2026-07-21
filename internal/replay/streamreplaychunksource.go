package replay

import (
	"sync/atomic"

	"github.com/ivknv/netpb/pkg/database"
)

type streamReplayChunkSource struct {
	currentSequenceNumber atomic.Int64
	chunkCh               chan database.Chunk
	resetCh               chan struct{}
	chunkChClosed         bool
	streamReplayID        int64
}

func newStreamReplayChunkSource() *streamReplayChunkSource {
	return &streamReplayChunkSource{
		chunkCh: make(chan database.Chunk),
		resetCh: make(chan struct{}, 1),
	}
}

func (s *streamReplayChunkSource) setCurrentSequenceNumber(sequenceNumber int64) {
	s.currentSequenceNumber.Store(sequenceNumber)
}

func (s *streamReplayChunkSource) CurrentSequenceNumber() int64 {
	return s.currentSequenceNumber.Load()
}

func (s *streamReplayChunkSource) ChunkChannel() chan database.Chunk {
	return s.chunkCh
}

func (s *streamReplayChunkSource) ResetChannel() chan struct{} {
	return s.resetCh
}

func (s *streamReplayChunkSource) Close() {
	if !s.chunkChClosed {
		close(s.chunkCh)
		s.chunkChClosed = true
	}
}

func (s *streamReplayChunkSource) StreamReplayID() int64 {
	return s.streamReplayID
}

func (s *streamReplayChunkSource) setStreamReplayID(streamReplayID int64) {
	s.streamReplayID = streamReplayID
}
