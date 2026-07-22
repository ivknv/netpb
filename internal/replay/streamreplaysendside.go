package replay

import (
	"context"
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
	return s.sendMatcher != nil ||
		s.accumulator.Len() > 0 ||
		(s.nextChunk != nil && s.nextChunk.Sender == types.Sender(s.streamReplay.agentRole))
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

func (s *streamReplaySendSide) onChunkAccumulated(chunkData []byte, endOfMessage bool) error {
	if !s.IsActive() {
		return ErrStreamMismatch
	}

	s.streamReplay.hasher.Write(common.HashableChunk{
		Sender:       types.Sender(s.streamReplay.agentRole),
		Receiver:     types.Receiver(s.streamReplay.serverRole),
		Data:         string(chunkData),
		EndOfMessage: endOfMessage,
	})

	if s.nextChunk != nil || s.sendMatcher == nil {
		for {
			err := s.checkSentChunk(chunkData, endOfMessage)

			if errors.Is(err, ErrStreamMismatch) {
				if err := s.switchStream(); err != nil {
					return err
				}
			} else {
				return err
			}
		}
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
		err := s.OnPostMatchPhase(matcher.MatchingChunk().MsgNumber, matcher.MatchingChunk().ChunkNumber+1)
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

	if s.nextChunk.Sender != types.Sender(s.streamReplay.agentRole) {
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

	// Get the next chunk. We are always one chunk ahead of the input
	_, err := s.streamReplay.requestNextChunk()
	return err
}

func (s *streamReplaySendSide) Write(buf []byte) (int, error) {
	if !s.IsActive() {
		return 0, ErrStreamMismatch
	}

	return s.accumulator.Write(buf)
}

func (s *streamReplaySendSide) OnPostMatchPhase(msgNumber int64, chunkNumber int64) error {
	return s.skipToMatchingChunk(msgNumber, chunkNumber)
}

func (s *streamReplaySendSide) switchStream() error {
	signature := database.ContentSignature{HashSoFar: s.streamReplay.hasher.HexSum()}

	s.logger.Debug("Switching streams", "HashSoFar", signature.HashSoFar)

	for {
		chunk, err := s.queries.MatchStreamByContent(signature)
		if err != nil {
			return err
		} else if chunk == nil {
			return ErrNoMatchingStream
		}

		err = s.router.RerouteStream(signature, s.streamReplay.streamReplayID, chunk)
		if err == errClaimStaleSequenceNumber {
			continue
		} else if err != nil {
			signature.MinStreamID = chunk.StreamID + 1
			continue
		}

		s.logger.Debug(
			"Stream switching succeeded",
			"StreamID", chunk.StreamID,
			"SequenceNumber", chunk.SequenceNumber,
		)

		oldChunk := s.nextChunk
		s.nextChunk = nil

		if oldChunk != nil {
			s.logger.Debug(
				"Replaying the previous stream",
				"StreamID",
				oldChunk.StreamID,
				"SequenceNumber",
				oldChunk.SequenceNumber,
			)

			err := func() error {
				ctx, cancel := context.WithCancel(s.router.ctx)
				defer cancel()

				chunks, err := s.queries.GetStreamChunks(ctx, oldChunk.StreamID)
				if err != nil {
					return err
				}

				for chunkOrError := range chunks {
					if chunkOrError.Err != nil {
						return chunkOrError.Err
					}

					if chunkOrError.Chunk.SequenceNumber <= oldChunk.SequenceNumber {
						func() {
							s.dispatcher.StallDeadline().Stall()
							defer s.dispatcher.StallDeadline().Unstall()

							s.router.SendChunk(*chunkOrError.Chunk)
						}()
					} else {
						break
					}
				}

				return nil
			}()

			if err != nil {
				return err
			}
		}

		s.catchUpToChunk(chunk.SequenceNumber)
		break
	}

	return nil
}

func (s *streamReplaySendSide) FinalizeWrite() error {
	s.logger.Debug("FinalizeWrite()")

	return s.accumulator.Finalize()
}

func (s *streamReplaySendSide) skipToMatchingChunk(msgNumber int64, chunkNumber int64) error {
	s.logger.Debug(
		"Skipping to matching chunk",
		"msgNumber", msgNumber,
		"chunkNumber", chunkNumber,
	)

	var chunk *database.Chunk
	var err error
	for {
		chunk, err = s.streamReplay.requestNextChunk()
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

func (s *streamReplaySendSide) catchUpToChunk(sequenceNumber types.SequenceNumber) error {
	s.logger.Debug("Skipping to matching chunk", "sequenceNumber", sequenceNumber)

	var chunk *database.Chunk
	var err error
	for {
		func() {
			s.dispatcher.StallDeadline().Stall()
			defer s.dispatcher.StallDeadline().Unstall()

			err = s.streamReplay.ackCurrentChunk()
			if err != nil {
				return
			}

			chunk, err = s.router.RecvChunk(s.streamReplay.streamReplayID)
		}()

		if err != nil {
			return err
		}

		s.streamReplay.acceptChunk(chunk)

		if chunk == nil {
			break
		}

		if chunk.SequenceNumber >= sequenceNumber {
			break
		}
	}

	return nil
}

func (s *streamReplaySendSide) AcceptChunk(chunk *database.Chunk) {
	if chunk != nil {
		s.logger.Debug("Accepting chunk", "sequenceNumber", chunk.SequenceNumber)
	} else {
		s.logger.Debug("Accepting nil chunk")
	}

	s.nextChunk = chunk
}

func (s *streamReplaySendSide) AckChunk() error {
	if s.nextChunk != nil && s.nextChunk.Sender == types.Sender(s.streamReplay.agentRole) {
		s.logger.Debug("Sending ACK to ReplaySession", "sequenceNumber", s.nextChunk.SequenceNumber)

		return s.dispatcher.AckChunk(s.nextChunk.SequenceNumber)
	}

	return nil
}
