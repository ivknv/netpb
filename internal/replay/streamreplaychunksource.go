package replay

import (
	"sync/atomic"

	"github.com/ivknv/netpb/pkg/types"
	"github.com/ivknv/netpb/pkg/database"
)

type streamReplayChunkSource struct {
	currentSequenceNumber atomic.Int64
	chunkCh               chan database.Chunk
	streamReplayID        types.StreamReplayID
}

func newStreamReplayChunkSource() *streamReplayChunkSource {
	return &streamReplayChunkSource{chunkCh: make(chan database.Chunk)}
}

func (s *streamReplayChunkSource) setCurrentSequenceNumber(sequenceNumber types.SequenceNumber) {
	for {
		current := s.currentSequenceNumber.Load()

		if current >= int64(sequenceNumber) {
			break
		}

		if s.currentSequenceNumber.CompareAndSwap(current, int64(sequenceNumber)) {
			break
		}
	}
}

func (s *streamReplayChunkSource) CurrentSequenceNumber() types.SequenceNumber {
	return types.SequenceNumber(s.currentSequenceNumber.Load())
}

func (s *streamReplayChunkSource) ChunkChannel() chan database.Chunk {
	return s.chunkCh
}

func (s *streamReplayChunkSource) StreamReplayID() types.StreamReplayID {
	return s.streamReplayID
}

func (s *streamReplayChunkSource) setStreamReplayID(streamReplayID types.StreamReplayID) {
	s.streamReplayID = streamReplayID
}
