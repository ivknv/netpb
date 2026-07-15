package replay

import (
	"context"

	"github.com/ivknv/netpb/pkg/database"
)

type streamReplayChunkSource struct {
	ctx           context.Context
	chunkCh       chan database.Chunk
	chunkChClosed bool
	inUse         bool
}

func newStreamReplayChunkSource(ctx context.Context) *streamReplayChunkSource {
	return &streamReplayChunkSource{
		ctx:     ctx,
		chunkCh: make(chan database.Chunk),
	}
}

func (s *streamReplayChunkSource) ChunkChannel() chan database.Chunk {
	return s.chunkCh
}

func (s *streamReplayChunkSource) GetNextChunk() (*database.Chunk, error) {
	chunk, ok := <-s.chunkCh

	if !ok {
		err := context.Cause(s.ctx)
		if err != nil && err != context.Canceled {
			return nil, err
		}

		return nil, nil
	}

	return &chunk, nil
}

func (s *streamReplayChunkSource) Close() {
	if !s.chunkChClosed {
		close(s.chunkCh)
		s.chunkChClosed = true
	}
}

func (s *streamReplayChunkSource) IsInUse() bool {
	return s.inUse
}

func (s *streamReplayChunkSource) setInUse() {
	s.inUse = true
}
