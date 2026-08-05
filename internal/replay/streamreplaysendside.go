package replay

import (
	"log/slog"

	"github.com/ivknv/netpb/internal/common"
	"github.com/ivknv/netpb/pkg/database"
	"github.com/ivknv/netpb/pkg/types"
)

type streamReplaySendSide struct {
	currentChunk *database.Chunk
	accumulator  *common.ChunkAccumulator

	logger *slog.Logger

	dispatcher   *replayDispatcher
	streamReplay *StreamReplay
}

func (s *streamReplaySendSide) IsActive() bool {
	return s.streamReplay.Direction()&StreamReplayDirectionSend == StreamReplayDirectionSend
}

func (s *streamReplaySendSide) onChunkAccumulated(chunkData []byte, endOfMessage bool) error {
	s.streamReplay.hasher.Write(common.HashableChunk{
		Sender:       types.Sender(s.streamReplay.agentRole),
		Receiver:     types.Receiver(s.streamReplay.serverRole),
		Data:         string(chunkData),
		EndOfMessage: endOfMessage,
	})

	currentHash := s.streamReplay.hasher.HexSum()

	verifyChunk := func(chunk *database.Chunk) bool {
		if chunk == nil {
			return len(chunkData) == 0 && endOfMessage
		}

		return chunk.HashSoFar == currentHash
	}

	var receivedChunkMatches bool

	if s.currentChunk == nil {
		var err error
		receivedChunkMatches, err = s.streamReplay.requestNextChunk(verifyChunk)

		if err != nil {
			return err
		}
	} else {
		receivedChunkMatches = verifyChunk(s.currentChunk)
	}

	if !receivedChunkMatches {
		if err := s.streamReplay.switchStreamByContent(); err != nil {
			return err
		}
	}

	return s.streamReplay.ackCurrentChunk()
}

func (s *streamReplaySendSide) Write(buf []byte) (int, error) {
	if !s.IsActive() {
		err := s.streamReplay.switchStreamByDirection(
			types.Sender(s.streamReplay.agentRole),
			types.Receiver(s.streamReplay.serverRole),
		)
		if err != nil {
			return 0, err
		}
	}

	return s.accumulator.Write(buf)
}

func (s *streamReplaySendSide) FinalizeWrite() error {
	s.logger.Debug("FinalizeWrite()")

	if !s.IsActive() {
		err := s.streamReplay.switchStreamByDirection(
			types.Sender(s.streamReplay.agentRole),
			types.Receiver(s.streamReplay.serverRole),
		)
		if err != nil {
			return err
		}
	}

	return s.accumulator.Finalize()
}

func (s *streamReplaySendSide) AcceptChunk(chunk *database.Chunk) {
	if chunk != nil {
		if chunk.Sender == types.Sender(s.streamReplay.agentRole) {
			s.logger.Debug("Accepting chunk", "sequenceNumber", chunk.SequenceNumber)
		} else {
			chunk = nil
		}
	} else {
		s.logger.Debug("Accepting nil chunk")
	}

	s.currentChunk = chunk
}

func (s *streamReplaySendSide) AckChunk() error {
	chunk := s.currentChunk
	if chunk == nil {
		return nil
	}

	s.logger.Debug("Sending ACK to ReplaySession", "sequenceNumber", chunk.SequenceNumber)
	s.currentChunk = nil

	return s.dispatcher.AckChunk(chunk.SequenceNumber)
}
