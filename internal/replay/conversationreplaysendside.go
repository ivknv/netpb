package replay

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"sync"

	"github.com/ivknv/netpb/pkg/database"
)

type conversationReplaySendSide struct {
	mutex       sync.Mutex
	buf         *bytes.Buffer
	sendMatcher *OutgoingMessageMatcher
	nextChunk   *database.Chunk

	clientRole string
	serverRole string
	label      string
	chunkSize  int
	logger     *slog.Logger
	session    *ReplaySession

	onNextChunkRequested func() (*database.Chunk, error)
	onMatch func(chan database.Chunk)
}

func (s *conversationReplaySendSide) IsActive() bool {
	s.mutex.Lock()
	defer s.mutex.Unlock()

	return s.isActiveUnsafe()
}

func (s *conversationReplaySendSide) isActiveUnsafe() bool {
	return s.sendMatcher != nil || s.buf.Len() > 0 || (s.nextChunk != nil && s.nextChunk.Sender == s.clientRole)
}

func (s *conversationReplaySendSide) Begin() error {
	matcher := s.session.makeOutgoingMessageMatcher(s.clientRole, s.serverRole, s.label)

	s.mutex.Lock()
	s.sendMatcher = matcher
	s.mutex.Unlock()

	s.logger.Debug(
		"Matching conversation by initial outgoing message",
		"clientRole", s.clientRole,
		"serverRole", s.serverRole,
		"label", s.label,
	)

	return nil
}

func (s *conversationReplaySendSide) Close() error {
	s.mutex.Lock()
	defer s.mutex.Unlock()

	s.sendMatcher = nil

	return nil
}

func (s *conversationReplaySendSide) writeMatchPhase(buf []byte) (int, *database.Chunk, error) {
	s.mutex.Lock()
	defer s.mutex.Unlock()

	offset := 0

	if s.nextChunk != nil {
		if !s.isActiveUnsafe() {
			return 0, nil, ErrMessageMismatch
		}

		return 0, nil, nil
	}

	if !s.isActiveUnsafe() {
		return 0, nil, ErrMessageMismatch
	}

	matcher := s.sendMatcher

	for {
		// We have to identify the conversation based on sent data chunks first.
		n, err := matcher.Write(buf)
		offset += n
		buf = buf[n:]

		if err != nil || matcher.MatchingChunk() == nil {
			return offset, nil, err
		}

		chunkCh := s.session.ClaimConversation(matcher.Signature(false), matcher.MatchingChunk())
		if chunkCh == nil {
			s.logger.Debug(
				"Retrying outgoing message match due to conflict (conversation already claimed)",
				"SequenceNumber", matcher.MatchingChunk().SequenceNumber,
				"ConversationID", matcher.MatchingChunk().ConversationID,
				"MsgID", matcher.MatchingChunk().MsgID,
				"ChunkNumber", matcher.MatchingChunk().ChunkNumber,
				"Sender", matcher.MatchingChunk().Sender,
				"Receiver", matcher.MatchingChunk().Receiver,
				"Label", matcher.MatchingChunk().Label,
				"clientRole", s.clientRole,
				"serverRole", s.serverRole,
			)
			matcher.SetMinConversationID(matcher.MatchingChunk().ConversationID + 1)
			matcher.ResetMatch()

			err = matcher.Match(false)
			if err != nil && !errors.Is(err, ErrMessageIsAmbiguous) {
				return offset, nil, err
			}
		} else {
			s.onMatch(chunkCh)
			break
		}
	}

	s.logger.Debug(
		"Outgoing message successfully matched",
		"SequenceNumber", matcher.MatchingChunk().SequenceNumber,
		"ConversationID", matcher.MatchingChunk().ConversationID,
		"MsgID", matcher.MatchingChunk().MsgID,
		"ChunkNumber", matcher.MatchingChunk().ChunkNumber,
		"Sender", matcher.MatchingChunk().Sender,
		"Receiver", matcher.MatchingChunk().Receiver,
		"Label", matcher.MatchingChunk().Label,
		"clientRole", s.clientRole,
		"serverRole", s.serverRole,
	)

	s.sendMatcher = nil

	return offset, matcher.MatchingChunk(), nil
}

func (s *conversationReplaySendSide) Write(buf []byte) (int, error) {
	// An extra guard just to be sure nothing weird happens when buf is empty
	if len(buf) == 0 {
		return 0, nil
	}

	offset, matchedChunk, err := s.writeMatchPhase(buf)
	if err != nil {
		return offset, err
	}

	if matchedChunk != nil {
		if err := s.OnPostMatchPhase(matchedChunk.SequenceNumber + 1); err != nil {
			return offset, err
		}
	}

	n, err := func() (int, error) {
		s.mutex.Lock()
		defer s.mutex.Unlock()

		return s.buf.Write(buf[offset:])
	}()

	offset += n
	if err != nil {
		return offset, err
	}

	return offset, s.checkSentChunks(false)
}

func (s *conversationReplaySendSide) OnPostMatchPhase(sequenceNumber int64) error {
	return s.skipToMatchingChunk(sequenceNumber)
}

func (s *conversationReplaySendSide) finalizeWriteMatchPhase() (*database.Chunk, error) {
	s.mutex.Lock()
	defer s.mutex.Unlock()

	if !s.isActiveUnsafe() {
		return nil, ErrMessageMismatch
	}

	if s.nextChunk != nil {
		return nil, nil
	}

	matcher := s.sendMatcher

	for {
		if err := matcher.Match(true); err != nil {
			return nil, err
		}

		chunkCh := s.session.ClaimConversation(matcher.Signature(true), matcher.MatchingChunk())
		if chunkCh == nil {
			s.logger.Debug(
				"Retrying outgoing message match due to conflict (conversation already claimed)",
				"SequenceNumber", matcher.MatchingChunk().SequenceNumber,
				"ConversationID", matcher.MatchingChunk().ConversationID,
				"MsgID", matcher.MatchingChunk().MsgID,
				"ChunkNumber", matcher.MatchingChunk().ChunkNumber,
				"Sender", matcher.MatchingChunk().Sender,
				"Receiver", matcher.MatchingChunk().Receiver,
				"Label", matcher.MatchingChunk().Label,
				"clientRole", s.clientRole,
				"serverRole", s.serverRole,
			)

			matcher.SetMinConversationID(matcher.MatchingChunk().ConversationID + 1)
			matcher.ResetMatch()
		} else {
			s.onMatch(chunkCh)
			break
		}
	}

	s.logger.Debug(
		"Outgoing message successfully matched",
		"SequenceNumber", matcher.MatchingChunk().SequenceNumber,
		"ConversationID", matcher.MatchingChunk().ConversationID,
		"MsgID", matcher.MatchingChunk().MsgID,
		"ChunkNumber", matcher.MatchingChunk().ChunkNumber,
		"Sender", matcher.MatchingChunk().Sender,
		"Receiver", matcher.MatchingChunk().Receiver,
		"Label", matcher.MatchingChunk().Label,
		"clientRole", s.clientRole,
		"serverRole", s.serverRole,
	)

	s.sendMatcher = nil

	return matcher.MatchingChunk(), nil
}

func (s *conversationReplaySendSide) FinalizeWrite() error {
	matchingChunk, err := s.finalizeWriteMatchPhase()
	if err != nil {
		return err
	}

	if matchingChunk != nil {
		if err := s.OnPostMatchPhase(matchingChunk.SequenceNumber + 1); err != nil {
			return err
		}
	}

	return s.checkSentChunks(true)
}

func (s *conversationReplaySendSide) skipToMatchingChunk(sequenceNumber int64) error {
	s.logger.Debug("Skipping to matching chunk", "sequenceNumber", sequenceNumber)

	for {
		chunk, err := s.onNextChunkRequested()
		if err != nil {
			return err
		}

		if chunk == nil || chunk.SequenceNumber >= sequenceNumber {
			break
		}
	}

	return nil
}

func (s *conversationReplaySendSide) checkSentChunks(finalize bool) error {
	for {
		bufLen, nextChunk, loopCondition := func() (int, *database.Chunk, bool) {
			s.mutex.Lock()
			defer s.mutex.Unlock()

			bufLen := s.buf.Len()

			if !finalize && bufLen < s.chunkSize {
				return 0, nil, false
			}

			return s.buf.Len(), s.nextChunk, finalize || s.buf.Len() >= s.chunkSize
		}()

		if !loopCondition {
			break
		}

		// We want to get the next chunk from the database and then see if it
		// matches what we have in the buffer.
		// If it doesn't, the function will fail with ErrMessageMismatch
		if nextChunk == nil || nextChunk.Sender != s.clientRole {
			// No more chunks are expected
			if bufLen != 0 {
				return ErrMessageMismatch
			}

			break
		}

		bufferedChunk, bufLen := func() ([]byte, int) {
			s.mutex.Lock()
			defer s.mutex.Unlock()

			bufferedChunk := s.buf.Next(s.chunkSize)
			bufLen = s.buf.Len()

			return bufferedChunk, bufLen
		}()

		if !bytes.Equal(bufferedChunk, nextChunk.Data) {
			return ErrMessageMismatch
		}

		if len(bufferedChunk) <= s.chunkSize && bufLen == 0 && finalize {
			// This looks like the final chunk in the message

			if !nextChunk.Final {
				return ErrMessageMismatch
			}

			if _, err := s.onNextChunkRequested(); err != nil {
				return err
			}
			break
		}

		// Get the next chunk. We are always one chunk ahead of the input
		if _, err := s.onNextChunkRequested(); err != nil {
			return err
		}
	}

	// Shrink the buffer
	func() {
		s.mutex.Lock()
		defer s.mutex.Unlock()

		s.buf = bytes.NewBuffer(bytes.Clone(s.buf.Bytes()))
	}()

	return nil
}

func (s *conversationReplaySendSide) AcceptChunk(chunk *database.Chunk) {
	if chunk != nil {
		s.logger.Debug("Accepting chunk", "sequenceNumber", chunk.SequenceNumber)
	} else {
		s.logger.Debug("Accepting nil chunk")
	}

	s.mutex.Lock()
	defer s.mutex.Unlock()

	s.nextChunk = chunk
}

func (s *conversationReplaySendSide) AckChunk() error {
	s.mutex.Lock()
	lastChunk := s.nextChunk
	s.mutex.Unlock()

	if lastChunk != nil && lastChunk.Sender == s.clientRole {
		s.logger.Debug("Sending ACK to ReplaySession", "sequenceNumber", lastChunk.SequenceNumber)

		select {
		case s.session.getAckChannel() <- lastChunk.SequenceNumber:
			return nil
		case <-s.session.Context().Done():
			return context.Cause(s.session.Context())
		}
	}

	return nil
}
