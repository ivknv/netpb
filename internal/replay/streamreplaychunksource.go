package replay

import (
	"sync/atomic"

	"github.com/ivknv/netpb/pkg/types"
	"github.com/ivknv/netpb/pkg/database"
)

type streamReplayChunkSource struct {
	currentSequenceNumber atomic.Int64
	chunkCh               chan database.Chunk
	resetCh               chan struct{}
	chunkChClosed         bool
	streamReplayID        types.StreamReplayID
}

func newStreamReplayChunkSource() *streamReplayChunkSource {
	return &streamReplayChunkSource{
		chunkCh: make(chan database.Chunk),
		resetCh: make(chan struct{}, 1),
	}
}

func (s *streamReplayChunkSource) setCurrentSequenceNumber(sequenceNumber types.SequenceNumber) {
	s.currentSequenceNumber.Store(int64(sequenceNumber))
}

func (s *streamReplayChunkSource) CurrentSequenceNumber() types.SequenceNumber {
	return types.SequenceNumber(s.currentSequenceNumber.Load())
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

func (s *streamReplayChunkSource) StreamReplayID() types.StreamReplayID {
	return s.streamReplayID
}

func (s *streamReplayChunkSource) setStreamReplayID(streamReplayID types.StreamReplayID) {
	s.streamReplayID = streamReplayID
}
