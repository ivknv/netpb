package replay

import (
	"bytes"
	"io"
	"log/slog"

	"github.com/ivknv/netpb/pkg/database"
)

type streamReplayRecvSide struct {
	buf          *bytes.Buffer
	currentChunk *database.Chunk

	// Flag that is used to help determine the direction after
	// [StreamReplay.BeginRecv] was called but no chunks were read from
	// the channel yet.
	awaitingRecv bool

	clientRole     string
	serverRole     string
	chunkSize      int
	logger         *slog.Logger
	streamReplayID int64

	dispatcher *replayDispatcher
	queries    *replayQueries
	router     *streamRouter

	onNextChunkRequested func() (*database.Chunk, error)
}

func (r *streamReplayRecvSide) IsActive() bool {
	return r.awaitingRecv || r.buf.Len() > 0 || (r.currentChunk != nil && r.currentChunk.Sender == r.serverRole)
}

func (r *streamReplayRecvSide) Begin() error {
	r.logger.Debug(
		"Matching stream by initial incoming message",
		"clientRole", r.clientRole,
		"serverRole", r.serverRole,
	)

	sig := database.DirectionSignature{
		Sender:   r.serverRole,
		Receiver: r.clientRole,
	}

	claimSuccess := false
	for !claimSuccess {
		chunk, err := r.queries.MatchByDirection(sig)
		if err != nil {
			return err
		}

		claimSuccess = r.router.ClaimStream(r.streamReplayID, sig, chunk)
		if !claimSuccess {
			r.logger.Debug(
				"Retrying incoming message match due to conflict (stream already claimed)",
				"SequenceNumber", chunk.SequenceNumber,
				"StreamID", chunk.StreamID,
				"MsgID", chunk.MsgID,
				"ChunkNumber", chunk.ChunkNumber,
				"Sender", chunk.Sender,
				"Receiver", chunk.Receiver,
				"clientRole", r.clientRole,
				"serverRole", r.serverRole,
			)

			sig.MinStreamID = chunk.StreamID + 1
		}
	}

	r.OnPostMatchPhase()

	return nil
}

func (r *streamReplayRecvSide) OnPostMatchPhase() {
	r.awaitingRecv = true
}

func (r *streamReplayRecvSide) Read(buf []byte) (int, error) {
	offset := 0
	for {
		n, err := r.buf.Read(buf[offset:])

		offset += n
		if err != io.EOF {
			return offset, err
		} else if !r.IsActive() {
			return offset, io.EOF
		}

		if offset >= len(buf) {
			return offset, nil
		}

		r.buf.Reset()

		chunk, err := r.onNextChunkRequested()
		if err != nil {
			return offset, err
		}

		if chunk == nil || chunk.Sender != r.serverRole {
			return offset, io.EOF
		}
	}
}

func (r *streamReplayRecvSide) AcceptChunk(chunk *database.Chunk) {
	if chunk != nil {
		r.logger.Debug("Accepting chunk", "sequenceNumber", chunk.SequenceNumber)
	} else {
		r.logger.Debug("Accepting nil chunk")
	}

	r.awaitingRecv = false
	r.currentChunk = chunk

	if chunk != nil && chunk.Receiver == r.clientRole {
		_, _ = r.buf.Write([]byte(chunk.Data))
	}
}

func (r *streamReplayRecvSide) AckChunk() error {
	lastChunk := r.currentChunk

	if lastChunk != nil && lastChunk.Receiver == r.clientRole {
		r.logger.Debug("Sending ACK to ReplaySession", "sequenceNumber", lastChunk.SequenceNumber)

		return r.dispatcher.AckChunk(lastChunk.SequenceNumber)
	}

	return nil
}
