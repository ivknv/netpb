package replay

import (
	"bytes"
	"context"
	"errors"
	"io"

	"github.com/ivknv/netpb/internal/database"
)

type ConversationReplayDirection int

const (
	ConversationReplayDirectionRecv ConversationReplayDirection = -1
	ConversationReplayDirectionNone ConversationReplayDirection = 0
	ConversationReplayDirectionSend ConversationReplayDirection = 1
)

type ConversationReplay struct {
	session     *ReplaySession
	clientRole  string
	serverRole  string
	chunkCh     chan database.Chunk
	sendMatcher *SendFlowMatcher
	sendBuf     *bytes.Buffer
	recvBuf     *bytes.Buffer
	nextChunk   *database.Chunk
	chunkSize   int
}

func newConversationReplay(session *ReplaySession, clientRole string, serverRole string) *ConversationReplay {
	return &ConversationReplay{
		session:    session,
		clientRole: clientRole,
		serverRole: serverRole,
		sendBuf:    bytes.NewBuffer(make([]byte, 0)),
		recvBuf:    bytes.NewBuffer(make([]byte, 0)),
		chunkSize:  session.ChunkSize(),
	}
}

func (r *ConversationReplay) Direction() ConversationReplayDirection {
	if r.sendMatcher != nil || r.sendBuf.Len() > 0 || (r.nextChunk != nil && r.nextChunk.Sender == r.clientRole) {
		return ConversationReplayDirectionSend
	}

	if r.recvBuf.Len() > 0 || (r.nextChunk != nil && r.nextChunk.Sender == r.serverRole) {
		return ConversationReplayDirectionRecv
	}

	return ConversationReplayDirectionNone
}

func (r *ConversationReplay) BeginSend() error {
	matcher, err := r.session.makeSendFlowMatcher(r.clientRole, r.serverRole)
	if err != nil {
		return err
	}

	r.sendMatcher = matcher

	return nil
}

func (r *ConversationReplay) BeginRecv() error {
	for r.chunkCh == nil {
		chunk, err := r.session.matchRecvFlow(r.serverRole, r.clientRole)
		if err != nil {
			return err
		}

		r.chunkCh = r.session.UseConversation(chunk.ConversationID)
	}

	if err := r.advanceChunk(); err != nil {
		return err
	}

	return nil
}

func (r *ConversationReplay) Read(buf []byte) (int, error) {
	offset := 0
	for {
		n, err := r.recvBuf.Read(buf[offset:])
		offset += n
		if err != io.EOF {
			return offset, err
		} else if r.nextChunk == nil || r.nextChunk.Sender != r.serverRole {
			return offset, io.EOF
		}

		if offset >= len(buf) {
			return offset, nil
		}

		r.recvBuf.Reset()

		if err := r.advanceChunk(); err != nil {
			return offset, err
		}

		if r.nextChunk == nil || r.nextChunk.Sender != r.serverRole {
			return offset, io.EOF
		}
	}
}

func (r *ConversationReplay) Write(buf []byte) (int, error) {
	// An extra guard just to be sure nothing weird happens when buf is empty
	if len(buf) == 0 {
		return 0, nil
	}

	offset := 0

	if r.ConversationID() == 0 {
		if r.Direction() != ConversationReplayDirectionSend && r.Direction() != ConversationReplayDirectionNone {
			return 0, ErrFlowMismatch
		}

		for {
			// We have to identify the conversation based on sent data chunks first.
			n, err := r.sendMatcher.Write(buf)
			offset += n
			buf = buf[n:]

			if err != nil || r.sendMatcher.MatchingChunk() == nil {
				return offset, err
			}

			r.chunkCh = r.session.UseConversation(r.sendMatcher.MatchingChunk().ConversationID)

			if r.chunkCh == nil {
				r.sendMatcher.SetMinConversationID(r.sendMatcher.MatchingChunk().ConversationID + 1)
				r.sendMatcher.ResetMatch()

				err = r.sendMatcher.Match(false)
				if err != nil && !errors.Is(err, database.ErrAmbiguousFlow) {
					return offset, err
				}
			} else {
				break
			}
		}

		if err := r.skipToMatchingChunk(); err != nil {
			return offset, err
		}

		if err := r.sendMatcher.Close(); err != nil {
			return offset, err
		}

		r.sendMatcher = nil
	} else if r.Direction() != ConversationReplayDirectionSend {
		return 0, ErrFlowMismatch
	}

	n, err := r.sendBuf.Write(buf)
	offset += n
	if err != nil {
		return n, err
	}

	err = r.checkSentChunks(false)
	if err != nil {
		return n, err
	}

	return n, nil
}

func (r *ConversationReplay) skipToMatchingChunk() error {
	for {
		if err := r.advanceChunk(); err != nil {
			return err
		}

		if r.nextChunk == nil {
			break
		}

		if r.nextChunk.SequenceNumber > r.sendMatcher.MatchingChunk().SequenceNumber {
			break
		}
	}

	return nil
}

func (r *ConversationReplay) FinalizeWrite() error {
	if r.ConversationID() == 0 {
		if r.Direction() != ConversationReplayDirectionSend && r.Direction() != ConversationReplayDirectionNone {
			return ErrFlowMismatch
		}

		for {
			if err := r.sendMatcher.Match(true); err != nil {
				if errors.Is(err, database.ErrAmbiguousFlow) {
					return ErrFlowMismatch
				}

				return err
			}

			r.chunkCh = r.session.UseConversation(r.sendMatcher.MatchingChunk().ConversationID)

			if r.chunkCh == nil {
				r.sendMatcher.SetMinConversationID(r.sendMatcher.MatchingChunk().ConversationID + 1)
				r.sendMatcher.ResetMatch()
			} else {
				break
			}
		}

		if err := r.skipToMatchingChunk(); err != nil {
			return err
		}

		if err := r.sendMatcher.Close(); err != nil {
			return err
		}

		r.sendMatcher = nil
	} else if r.Direction() != ConversationReplayDirectionSend {
		return ErrFlowMismatch
	}

	return r.checkSentChunks(true)
}

func (r *ConversationReplay) ConversationID() int64 {
	if r.nextChunk == nil {
		return 0
	}

	return r.nextChunk.ConversationID
}

// Check if the conversation is over (or has not been initialized)
func (r *ConversationReplay) IsOver() bool {
	return r.Direction() == ConversationReplayDirectionNone
}

func (r *ConversationReplay) ServerRole() string {
	return r.serverRole
}

func (r *ConversationReplay) ClientRole() string {
	return r.clientRole
}

func (r *ConversationReplay) Close() error {
	if r.sendMatcher != nil {
		if err := r.sendMatcher.Close(); err != nil {
			return err
		}

		r.sendMatcher = nil
	}

	return nil
}

func (r *ConversationReplay) checkSentChunks(finalize bool) error {
	for r.sendBuf.Len() >= r.chunkSize || finalize {
		// We want to get the next chunk from the database and then see if it
		// matches what we have in the buffer.
		// If it doesn't, the function will fail with ErrFlowMismatch
		if r.nextChunk == nil || r.nextChunk.Sender != r.clientRole {
			// No more chunks are expected
			if r.sendBuf.Len() != 0 {
				return ErrFlowMismatch
			}

			break
		}

		bufferedChunk := r.sendBuf.Next(r.chunkSize)

		if !bytes.Equal(bufferedChunk, r.nextChunk.Data) {
			return ErrFlowMismatch
		}

		if len(bufferedChunk) <= r.chunkSize && r.sendBuf.Len() == 0 {
			// This looks like the final chunk in the flow

			if !r.nextChunk.Final {
				return ErrFlowMismatch
			}

			if err := r.advanceChunk(); err != nil {
				return err
			}

			break
		}

		// Get the next chunk. We are always one chunk ahead of the input
		if err := r.advanceChunk(); err != nil {
			return err
		}
	}

	// Shrink the buffer
	r.sendBuf = bytes.NewBuffer(bytes.Clone(r.sendBuf.Bytes()))

	return nil
}

func (r *ConversationReplay) advanceChunk() error {
	r.session.stallDeadline.Stall()
	defer r.session.stallDeadline.Unstall()

	chunk, ok := <-r.chunkCh

	if !ok {
		err := context.Cause(r.session.Context())
		if err != nil && err != context.Canceled {
			return err
		}

		r.nextChunk = nil
	} else {
		r.nextChunk = &chunk

		if chunk.Receiver == r.clientRole {
			if _, err := r.recvBuf.Write(r.nextChunk.Data); err != nil {
				return err
			}
		}
	}

	return nil
}
