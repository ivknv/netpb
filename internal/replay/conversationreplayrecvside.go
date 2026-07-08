package replay

import (
	"bytes"
	"context"
	"io"
	"log/slog"
	"sync"

	"github.com/ivknv/netpb/pkg/database"
)

type conversationReplayRecvSide struct {
	mutex sync.Mutex
	buf   *bytes.Buffer
	currentChunk *database.Chunk

	// Flag that is used to help determine the direction after
	// [ConversationReplay.BeginRecv] was called but no chunks were read from
	// the channel yet.
	awaitingRecv bool

	clientRole string
	serverRole string
	label      string
	chunkSize  int
	logger     *slog.Logger
	session    *ReplaySession

	onNextChunkRequested func() (*database.Chunk, error)
	onMatch func(chan database.Chunk)
}

func (r *conversationReplayRecvSide) IsActive() bool {
	r.mutex.Lock()
	defer r.mutex.Unlock()

	return r.awaitingRecv || r.buf.Len() > 0 || (r.currentChunk != nil && r.currentChunk.Sender == r.serverRole)
}

func (r *conversationReplayRecvSide) Begin() error {
	r.logger.Debug(
		"Matching conversation by initial incoming message",
		"clientRole", r.clientRole,
		"serverRole", r.serverRole,
		"label", r.label,
	)

	sig := database.IncomingMessageSignature{
		Sender: r.serverRole,
		Receiver: r.clientRole,
		Label: r.label,
	}

	var chunkCh chan database.Chunk
	for chunkCh == nil {
		chunk, err := r.session.matchIncomingMsg(sig)
		if err != nil {
			return err
		}

		chunkCh = r.session.ClaimConversation(sig, chunk)

		if chunkCh == nil {
			r.logger.Debug(
				"Retrying incoming message match due to conflict (conversation already claimed)",
				"SequenceNumber", chunk.SequenceNumber,
				"ConversationID", chunk.ConversationID,
				"MsgID", chunk.MsgID,
				"ChunkNumber", chunk.ChunkNumber,
				"Sender", chunk.Sender,
				"Receiver", chunk.Receiver,
				"Label", chunk.Label,
				"clientRole", r.clientRole,
				"serverRole", r.serverRole,
			)

			sig.MinConversationID = chunk.ConversationID + 1
		}
	}

	r.OnPostMatchPhase()
	r.onMatch(chunkCh)

	return nil
}

func (r *conversationReplayRecvSide) OnPostMatchPhase() {
	r.mutex.Lock()
	r.awaitingRecv = true
	r.mutex.Unlock()
}

func (r *conversationReplayRecvSide) Read(buf []byte) (int, error) {
	offset := 0
	for {
		n, err := func() (int, error) {
			r.mutex.Lock()
			defer r.mutex.Unlock()

			return r.buf.Read(buf[offset:])
		}()

		offset += n
		if err != io.EOF {
			return offset, err
		} else if !r.IsActive() {
			return offset, io.EOF
		}

		if offset >= len(buf) {
			return offset, nil
		}

		func() {
			r.mutex.Lock()
			defer r.mutex.Unlock()

			r.buf.Reset()
		}()

		chunk, err := r.onNextChunkRequested()
		if err != nil {
			return offset, err
		}

		if chunk == nil || chunk.Sender != r.serverRole {
			return offset, io.EOF
		}
	}
}

func (r *conversationReplayRecvSide) Close() error {
	return nil
}

func (r *conversationReplayRecvSide) AcceptChunk(chunk *database.Chunk) {
	if chunk != nil {
		r.logger.Debug("Accepting chunk", "sequenceNumber", chunk.SequenceNumber)
	} else {
		r.logger.Debug("Accepting nil chunk")
	}

	r.mutex.Lock()
	defer r.mutex.Unlock()

	r.awaitingRecv = false
	r.currentChunk = chunk

	if chunk != nil && chunk.Receiver == r.clientRole {
		_, _ = r.buf.Write(chunk.Data)
	}
}

func (r *conversationReplayRecvSide) AckChunk() error {
	r.mutex.Lock()
	lastChunk := r.currentChunk
	r.mutex.Unlock()

	if lastChunk != nil && lastChunk.Receiver == r.clientRole {
		r.logger.Debug("Sending ACK to ReplaySession", "sequenceNumber", lastChunk.SequenceNumber)

		select {
		case r.session.getAckChannel() <- lastChunk.SequenceNumber:
			return nil
		case <-r.session.Context().Done():
			return context.Cause(r.session.Context())
		}
	}

	return nil
}
