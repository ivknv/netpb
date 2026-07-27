package replay

import (
	"errors"
	"log/slog"

	"github.com/ivknv/netpb/internal/common"
	"github.com/ivknv/netpb/pkg/database"
	"github.com/ivknv/netpb/pkg/types"
)

type streamReplaySendSide struct {
	sendMatcher *StreamContentMatcher
	nextChunk   *database.Chunk
	accumulator *common.ChunkAccumulator

	logger *slog.Logger

	dispatcher *replayDispatcher
	queries    *replayQueries
	router     *streamRouter

	streamReplay *StreamReplay
}

func (s *streamReplaySendSide) IsActive() bool {
	return s.streamReplay.Direction() & StreamReplayDirectionSend == StreamReplayDirectionSend
}

func (s *streamReplaySendSide) Begin() error {
	matcher := s.queries.MakeStreamContentMatcher()
	matcher.StartMessage(
		types.Sender(s.streamReplay.agentRole),
		types.Receiver(s.streamReplay.serverRole),
	)

	s.sendMatcher = matcher

	s.logger.Debug(
		"Matching stream by initial outgoing message",
		"agentRole", s.streamReplay.agentRole,
		"serverRole", s.streamReplay.serverRole,
	)

	return nil
}

func (s *streamReplaySendSide) switchStream() error {
	signature := database.ContentSignature{HashSoFar: s.streamReplay.hasher.HexSum()}

	// If we don't reset nextChunk to nil it might get ACKed later during
	// stream switching
	s.nextChunk = nil

	return s.streamReplay.switchStream(func(minSequenceNumber types.SequenceNumber) (*database.Chunk, error) {
		signature.MinSequenceNumber = minSequenceNumber
		return s.queries.MatchStreamByContent(signature)
	})
}

func (s *streamReplaySendSide) onChunkAccumulated(chunkData []byte, endOfMessage bool) error {
	s.streamReplay.hasher.Write(common.HashableChunk{
		Sender:       types.Sender(s.streamReplay.agentRole),
		Receiver:     types.Receiver(s.streamReplay.serverRole),
		Data:         string(chunkData),
		EndOfMessage: endOfMessage,
	})

	if s.sendMatcher == nil {
		for {
			if s.nextChunk == nil && s.IsActive() {
				if _, err := s.streamReplay.requestNextChunk(); err != nil {
					return err
				}
			}

			err := s.checkSentChunk(chunkData, endOfMessage)

			if errors.Is(err, ErrStreamMismatch) {
				if err := s.switchStream(); err != nil {
					return err
				}
			} else if err == nil {
				return s.streamReplay.ackCurrentChunk()
			} else {
				return err
			}
		}
	}

	if !s.IsActive() {
		// TODO: switchStream() like in recv side
		return ErrNoMatchingStream
	}

	matcher := s.sendMatcher

	_, err := matcher.WriteChunk(chunkData, endOfMessage)
	if err != nil {
		return err
	}

	if matcher.MatchingChunk() == nil {
		return nil
	}

	if err := s.claimLoop(); err != nil {
		return err
	}

	if matcher.MatchingChunk() != nil {
		err := s.skipToMatchingChunk(matcher.MatchingChunk().MsgNumber, matcher.MatchingChunk().ChunkNumber+1)
		if err != nil {
			return err
		}
	}

	return nil
}

func (s *streamReplaySendSide) claimLoop() error {
	matcher := s.sendMatcher

	for {
		claimErr := s.router.ClaimStream(
			s.streamReplay.streamReplayID,
			matcher.Signature(),
			matcher.MatchingChunk(),
		)
		if claimErr == nil {
			break
		}

		s.logger.Debug(
			"Retrying outgoing message match due to conflict (stream already claimed)",
			"SequenceNumber", matcher.MatchingChunk().SequenceNumber,
			"StreamID", matcher.MatchingChunk().StreamID,
			"MsgID", matcher.MatchingChunk().MsgID,
			"ChunkNumber", matcher.MatchingChunk().ChunkNumber,
			"Sender", matcher.MatchingChunk().Sender,
			"Receiver", matcher.MatchingChunk().Receiver,
			"agentRole", s.streamReplay.agentRole,
			"serverRole", s.streamReplay.serverRole,
		)

		if claimErr == errClaimConflict {
			matcher.SetMinStreamID(matcher.MatchingChunk().StreamID + 1)
		}

		matcher.ResetMatch()

		err := matcher.Match()
		if err != nil && !errors.Is(err, ErrStreamIsAmbiguous) {
			return err
		}
	}

	s.logger.Debug(
		"Outgoing message successfully matched",
		"SequenceNumber", matcher.MatchingChunk().SequenceNumber,
		"StreamID", matcher.MatchingChunk().StreamID,
		"MsgID", matcher.MatchingChunk().MsgID,
		"ChunkNumber", matcher.MatchingChunk().ChunkNumber,
		"Sender", matcher.MatchingChunk().Sender,
		"Receiver", matcher.MatchingChunk().Receiver,
		"agentRole", s.streamReplay.agentRole,
		"serverRole", s.streamReplay.serverRole,
	)

	s.sendMatcher = nil

	return nil
}

func (s *streamReplaySendSide) checkSentChunk(chunkData []byte, endOfMessage bool) error {
	if s.nextChunk == nil {
		// No more chunks are expected
		if len(chunkData) != 0 {
			return ErrStreamMismatch
		}

		return nil
	}

	if string(chunkData) != s.nextChunk.Data {
		return ErrStreamMismatch
	}

	if s.nextChunk.EndOfMessage != endOfMessage {
		return ErrStreamMismatch
	}

	return nil
}

func (s *streamReplaySendSide) Write(buf []byte) (int, error) {
	// TODO: switchStream() like in recv side when !IsActive()
	return s.accumulator.Write(buf)
}

func (s *streamReplaySendSide) FinalizeWrite() error {
	s.logger.Debug("FinalizeWrite()")
	// TODO: switchStream() like in recv side when !IsActive()

	return s.accumulator.Finalize()
}

func (s *streamReplaySendSide) skipToMatchingChunk(msgNumber int64, chunkNumber int64) error {
	s.logger.Debug(
		"Skipping to matching chunk",
		"msgNumber", msgNumber,
		"chunkNumber", chunkNumber,
	)

	for {
		chunk, err := s.streamReplay.requestNextChunk()
		if err != nil {
			return err
		}

		if chunk == nil {
			break
		}

		if chunk.MsgNumber > msgNumber {
			break
		}

		if chunk.MsgNumber == msgNumber && chunk.ChunkNumber >= chunkNumber {
			break
		}
	}

	return nil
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

	s.nextChunk = chunk
}

func (s *streamReplaySendSide) AckChunk() error {
	chunk := s.nextChunk
	if chunk == nil {
		return nil
	}

	s.logger.Debug("Sending ACK to ReplaySession", "sequenceNumber", chunk.SequenceNumber)
	s.nextChunk = nil

	return s.dispatcher.AckChunk(chunk.SequenceNumber)
}
