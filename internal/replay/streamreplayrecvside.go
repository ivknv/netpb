package replay

import (
	"bytes"
	"io"
	"log/slog"

	"github.com/ivknv/netpb/internal/common"
	"github.com/ivknv/netpb/pkg/database"
	"github.com/ivknv/netpb/pkg/types"
)

type streamReplayRecvSide struct {
	buf          *bytes.Buffer
	currentChunk *database.Chunk

	logger *slog.Logger

	dispatcher   *replayDispatcher
	streamReplay *StreamReplay
}

func (r *streamReplayRecvSide) IsActive() bool {
	return r.streamReplay.Direction()&StreamReplayDirectionRecv == StreamReplayDirectionRecv
}

func (r *streamReplayRecvSide) Read(buf []byte) (int, error) {
	if len(buf) == 0 {
		return 0, nil
	}

	verifyChunk := func(chunk *database.Chunk) bool {
		return chunk != nil && chunk.Receiver == types.Receiver(r.streamReplay.agentRole)
	}

	for {
		n, err := r.buf.Read(buf)
		if err != io.EOF || n > 0 {
			return n, err
		}

		if chunk := r.currentChunk; chunk != nil {
			if err := r.streamReplay.ackCurrentChunk(); err != nil {
				return n, err
			}

			if chunk.EndOfMessage {
				return n, io.EOF
			}
		}

		receivedChunkMatches, err := r.streamReplay.requestNextChunk(verifyChunk)
		if err != nil {
			return n, err
		} else if !receivedChunkMatches {
			err := r.streamReplay.switchStreamByDirection(
				types.Sender(r.streamReplay.serverRole),
				types.Receiver(r.streamReplay.agentRole),
			)
			if err != nil {
				return n, err
			}
		}
	}
}

func (r *streamReplayRecvSide) FinalizeRead() error {
	if r.buf.Len() != 0 {
		return ErrStreamMismatch
	}

	return nil
}

func (r *streamReplayRecvSide) AcceptChunk(chunk *database.Chunk) {
	r.buf.Reset()

	if chunk != nil {
		if chunk.Receiver == types.Receiver(r.streamReplay.agentRole) {
			r.logger.Debug("Accepting chunk", "sequenceNumber", chunk.SequenceNumber)

			_, _ = r.buf.WriteString(chunk.Data)
		} else {
			chunk = nil
		}
	} else {
		r.logger.Debug("Accepting nil chunk")
	}

	r.currentChunk = chunk
}

func (r *streamReplayRecvSide) AckChunk() error {
	chunk := r.currentChunk
	if chunk == nil {
		return nil
	}

	r.streamReplay.hasher.Write(common.HashableChunk{
		Sender:       chunk.Sender,
		Receiver:     chunk.Receiver,
		Data:         chunk.Data,
		EndOfMessage: chunk.EndOfMessage,
	})

	r.logger.Debug("Sending ACK to ReplaySession", "sequenceNumber", chunk.SequenceNumber)
	r.currentChunk = nil

	return r.dispatcher.AckChunk(chunk.SequenceNumber)
}
