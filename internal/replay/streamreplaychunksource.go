package replay

import (
	"github.com/ivknv/netpb/pkg/types"
	"github.com/ivknv/netpb/pkg/database"
)

type streamReplayChunkSource struct {
	currentSequenceNumber types.SequenceNumber
	chunkCh               chan database.Chunk
	streamReplayID        types.StreamReplayID
}

func newStreamReplayChunkSource() *streamReplayChunkSource {
	return &streamReplayChunkSource{chunkCh: make(chan database.Chunk)}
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
