package replay

import (
	"errors"
	"log/slog"

	"github.com/ivknv/netpb/internal/common"
	"github.com/ivknv/netpb/pkg/database"
	"github.com/ivknv/netpb/pkg/types"
)

type streamReplaySendSide struct {
	currentChunk   *database.Chunk
	accumulator *common.ChunkAccumulator

	logger *slog.Logger

	dispatcher *replayDispatcher
	streamReplay *StreamReplay
}

func (s *streamReplaySendSide) IsActive() bool {
	return s.streamReplay.Direction() & StreamReplayDirectionSend == StreamReplayDirectionSend
}

func (s *streamReplaySendSide) onChunkAccumulated(chunkData []byte, endOfMessage bool) error {
	s.streamReplay.hasher.Write(common.HashableChunk{
		Sender:       types.Sender(s.streamReplay.agentRole),
		Receiver:     types.Receiver(s.streamReplay.serverRole),
		Data:         string(chunkData),
		EndOfMessage: endOfMessage,
	})

	for {
		if s.currentChunk == nil && s.IsActive() {
			if _, err := s.streamReplay.requestNextChunk(); err != nil {
				return err
			}
		}

		err := s.checkSentChunk(chunkData, endOfMessage)

		if errors.Is(err, ErrStreamMismatch) {
			if err := s.streamReplay.switchStreamByContent(); err != nil {
				return err
			}
		} else if err == nil {
			return s.streamReplay.ackCurrentChunk()
		} else {
			return err
		}
	}
}

func (s *streamReplaySendSide) checkSentChunk(chunkData []byte, endOfMessage bool) error {
	if s.currentChunk == nil {
		// No more chunks are expected
		if len(chunkData) != 0 {
			return ErrStreamMismatch
		}

		return nil
	}

	if string(chunkData) != s.currentChunk.Data {
		return ErrStreamMismatch
	}

	if s.currentChunk.EndOfMessage != endOfMessage {
		return ErrStreamMismatch
	}

	return nil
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
