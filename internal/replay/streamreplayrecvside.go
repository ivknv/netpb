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

	dispatcher *replayDispatcher
	queries    *replayQueries
	router     *streamRouter

	streamReplay *StreamReplay
}

func (r *streamReplayRecvSide) IsActive() bool {
	return r.streamReplay.Direction() & StreamReplayDirectionRecv == StreamReplayDirectionRecv
}

func (r *streamReplayRecvSide) Begin() error {
	r.logger.Debug(
		"Matching stream by initial incoming message",
		"agentRole", r.streamReplay.agentRole,
		"serverRole", r.streamReplay.serverRole,
	)

	sig := database.DirectionSignature{
		Sender:   types.Sender(r.streamReplay.serverRole),
		Receiver: types.Receiver(r.streamReplay.agentRole),
	}

	for {
		chunk, err := r.queries.MatchByDirection(sig)
		if err != nil {
			return err
		}

		claimErr := r.router.ClaimStream(r.streamReplay.streamReplayID, sig, chunk)
		if claimErr == nil {
			break
		}

		r.logger.Debug(
			"Retrying incoming message match due to conflict (stream already claimed)",
			"SequenceNumber", chunk.SequenceNumber,
			"StreamID", chunk.StreamID,
			"MsgID", chunk.MsgID,
			"ChunkNumber", chunk.ChunkNumber,
			"Sender", chunk.Sender,
			"Receiver", chunk.Receiver,
			"agentRole", r.streamReplay.agentRole,
			"serverRole", r.streamReplay.serverRole,
		)

		if claimErr == errClaimConflict {
			sig.MinStreamID = chunk.StreamID + 1
		}
	}

	return nil
}

func (r *streamReplayRecvSide) switchStream() error {
	signature := database.DirectionWithHashSignature{
		HashSoFar: r.streamReplay.hasher.HexSum(),
		Sender:    types.Sender(r.streamReplay.serverRole),
		Receiver:  types.Receiver(r.streamReplay.agentRole),
	}

	// If we don't reset currentChunk to nil it might get ACKed later during
	// stream switching
	r.currentChunk = nil

	return r.streamReplay.switchStream(func(minSequenceNumber types.SequenceNumber) (*database.Chunk, error) {
		signature.MinSequenceNumber = minSequenceNumber
		return r.queries.MatchByDirectionWithHash(signature)
	})
}

func (r *streamReplayRecvSide) Read(buf []byte) (int, error) {
	if len(buf) == 0 {
		return 0, nil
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

		if _, err := r.streamReplay.requestNextChunk(); err != nil {
			return n, err
		}

		if r.currentChunk == nil {
			if err := r.switchStream(); err != nil {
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
