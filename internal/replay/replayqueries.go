package replay

import (
	"context"
	"log/slog"
	"sync/atomic"

	"github.com/ivknv/netpb/pkg/types"
	"github.com/ivknv/netpb/pkg/database"
)

type replayQueries struct {
	ctx      context.Context
	playbook *database.Playbook
	logger   *slog.Logger

	minSequenceNumber atomic.Int64
	streamClaimCache *streamClaimCache
}

func newReplayQueries(
	ctx context.Context,
	logger *slog.Logger,
	claimCache *streamClaimCache,
	playbook *database.Playbook,
) *replayQueries {
	return &replayQueries{
		ctx:              ctx,
		playbook:         playbook,
		logger:           logger,
		streamClaimCache: claimCache,
	}
}

func (q *replayQueries) Close() error {
	if q.playbook != nil {
		err := q.playbook.Close()
		if err != nil {
			return err
		}

		q.playbook = nil
	}

	return nil
}

func (q *replayQueries) MakeStreamContentMatcher() *StreamContentMatcher {
	return NewStreamContentMatcher(q.playbook.ChunkSize(), q.MatchStreamByFirstMessage)
}

func (q *replayQueries) MatchStreamByContent(sig database.ContentSignature) (*database.Chunk, error) {
	sig.MinSequenceNumber = max(sig.MinSequenceNumber, q.MinSequenceNumber())

	result, err := q.playbook.UseTx(func(tx *database.PlaybookTx) (any, error) {
		return tx.MatchByContent(q.ctx, sig)
	})
	if err != nil {
		return nil, err
	}

	chunk := result.(*database.Chunk)

	if chunk != nil {
		q.logger.Debug(
			"Found matching stream based on content",
			"MinSequenceNumber", sig.MinSequenceNumber,
			"MinStreamID", sig.MinStreamID,
			"Sender", chunk.Sender,
			"Receiver", chunk.Receiver,
			"SequenceNumber", chunk.SequenceNumber,
			"StreamID", chunk.StreamID,
			"MsgID", chunk.MsgID,
			"HashSoFar", chunk.HashSoFar,
		)
		return chunk, nil
	}

	q.logger.Debug(
		"No matching stream was found based on content",
		"MinSequenceNumber", sig.MinSequenceNumber,
		"MinStreamID", sig.MinStreamID,
	)

	return nil, ErrNoMatchingStream
}

func (q *replayQueries) MatchByDirection(sig database.DirectionSignature) (*database.Chunk, error) {
	sig.MinSequenceNumber = max(sig.MinSequenceNumber, q.MinSequenceNumber())

	lastClaimedID := q.streamClaimCache.GetLastClaimedID(sig)
	sig.MinStreamID = max(sig.MinStreamID, lastClaimedID+1)

	if lastClaimedID > 0 && sig.MinStreamID == lastClaimedID+1 {
		q.logger.Debug("MatchByDirection(): used claim cache", "minStreamID", sig.MinStreamID)
	}

	result, err := q.playbook.UseTx(func(tx *database.PlaybookTx) (any, error) {
		return tx.MatchByDirection(q.ctx, sig)
	})
	if err != nil {
		return nil, err
	}

	chunk := result.(*database.Chunk)

	if chunk != nil {
		q.logger.Debug(
			"Found matching stream based on direction",
			"MinSequenceNumber", sig.MinSequenceNumber,
			"MinStreamID", sig.MinStreamID,
			"Sender", sig.Sender,
			"Receiver", sig.Receiver,
			"SequenceNumber", chunk.SequenceNumber,
			"StreamID", chunk.StreamID,
			"MsgID", chunk.MsgID,
			"HashSoFar", chunk.HashSoFar,
		)
		return chunk, nil
	}

	q.logger.Debug(
		"No matching stream was found based on direction",
		"MinSequenceNumber", sig.MinSequenceNumber,
		"MinStreamID", sig.MinStreamID,
		"Sender", sig.Sender,
		"Receiver", sig.Receiver,
	)

	return nil, ErrNoMatchingStream
}

func (q *replayQueries) MatchByDirectionWithHash(sig database.DirectionWithHashSignature) (*database.Chunk, error) {
	sig.MinSequenceNumber = max(sig.MinSequenceNumber, q.MinSequenceNumber())

	result, err := q.playbook.UseTx(func(tx *database.PlaybookTx) (any, error) {
		return tx.MatchByDirectionWithHash(q.ctx, sig)
	})
	if err != nil {
		return nil, err
	}

	chunk := result.(*database.Chunk)

	if chunk != nil {
		q.logger.Debug(
			"Found matching stream based on direction and previous chunk hash",
			"MinSequenceNumber", sig.MinSequenceNumber,
			"Sender", sig.Sender,
			"Receiver", sig.Receiver,
			"SequenceNumber", chunk.SequenceNumber,
			"StreamID", chunk.StreamID,
			"MsgID", chunk.MsgID,
			"HashSoFar", chunk.HashSoFar,
		)
		return chunk, nil
	}

	q.logger.Debug(
		"No matching stream was found based on direction and previous chunk hash",
		"MinSequenceNumber", sig.MinSequenceNumber,
		"HashSoFar", sig.HashSoFar,
		"Sender", sig.Sender,
		"Receiver", sig.Receiver,
	)

	return nil, ErrNoMatchingStream
}

func (q *replayQueries) MatchByPeerNames(sig database.PeerSignature) (*database.Chunk, error) {
	sig.MinSequenceNumber = max(sig.MinSequenceNumber, q.MinSequenceNumber())

	lastClaimedID := q.streamClaimCache.GetLastClaimedID(sig)
	sig.MinStreamID = max(sig.MinStreamID, lastClaimedID+1)

	if lastClaimedID > 0 && sig.MinStreamID == lastClaimedID+1 {
		q.logger.Debug("MatchByPeerNames(): used claim cache", "minStreamID", sig.MinStreamID)
	}

	result, err := q.playbook.UseTx(func(tx *database.PlaybookTx) (any, error) {
		return tx.MatchByPeerNames(q.ctx, sig)
	})
	if err != nil {
		return nil, err
	}

	chunk := result.(*database.Chunk)

	if chunk != nil {
		q.logger.Debug(
			"Found matching stream by peer names",
			"MinSequenceNumber", sig.MinSequenceNumber,
			"MinStreamID", sig.MinStreamID,
			"Peer1", sig.Peer1,
			"Peer2", sig.Peer2,
			"SequenceNumber", chunk.SequenceNumber,
			"StreamID", chunk.StreamID,
			"MsgID", chunk.MsgID,
			"HashSoFar", chunk.HashSoFar,
		)
		return chunk, nil
	}

	q.logger.Debug(
		"No matching stream found based on peer names",
		"MinSequenceNumber", sig.MinSequenceNumber,
		"MinStreamID", sig.MinStreamID,
		"Peer1", sig.Peer1,
		"Peer2", sig.Peer2,
	)

	return nil, ErrNoMatchingStream
}

func (q *replayQueries) MatchStreamByFirstMessage(sig database.ContentSignature) (*database.Chunk, error) {
	lastClaimedID := q.streamClaimCache.GetLastClaimedID(sig)

	sig.MinSequenceNumber = max(sig.MinSequenceNumber, q.MinSequenceNumber())
	sig.MinStreamID = max(sig.MinStreamID, lastClaimedID+1)

	if lastClaimedID > 0 && sig.MinStreamID == lastClaimedID+1 {
		q.logger.Debug("MatchStreamByContent(): used claim cache", "minStreamID", sig.MinStreamID)
	}

	q.logger.Debug(
		"Matching a stream by content",
		"MinSequenceNumber", sig.MinSequenceNumber,
		"MinStreamID", sig.MinStreamID,
		"HashSoFar", sig.HashSoFar,
	)

	result, err := q.playbook.UseTx(func(tx *database.PlaybookTx) (any, error) {
		return tx.MatchByFirstMessageContent(q.ctx, sig)
	})
	if err != nil {
		return nil, err
	}

	chunk := result.(*database.Chunk)

	if chunk != nil {
		q.logger.Debug(
			"Found a matching stream based on content",
			"MinSequenceNumber", sig.MinSequenceNumber,
			"MinStreamID", sig.MinStreamID,
			"HashSoFar", sig.HashSoFar,
			"SequenceNumber", chunk.SequenceNumber,
			"StreamID", chunk.StreamID,
			"MsgID", chunk.MsgID,
		)
	} else {
		q.logger.Debug(
			"Could not match stream based on content",
			"err", err,
			"MinSequenceNumber", sig.MinSequenceNumber,
			"MinStreamID", sig.MinStreamID,
			"HashSoFar", sig.HashSoFar,
		)
	}

	return chunk, err
}

func (q *replayQueries) GetMessageLength(msgID types.MessageID) (int64, error) {
	length, err := q.playbook.UseTx(func(tx *database.PlaybookTx) (any, error) {
		return tx.GetMessageLength(q.ctx, msgID)
	})
	return length.(int64), err
}

func (q *replayQueries) GetAllChunks() (<-chan database.ChunkOrError, error) {
	output := make(chan database.ChunkOrError)

	tx, err := q.playbook.Begin()
	if err != nil {
		return nil, err
	}

	go func() {
		defer close(output)
		defer func() { _ = tx.Rollback() }()

		chunkCh := tx.GetAllChunks(q.ctx)

		for ch := range chunkCh {
			output <- ch
		}
	}()

	return output, nil
}

func (q *replayQueries) GetStreamChunks(ctx context.Context, streamID types.StreamID) (<-chan database.ChunkOrError, error) {
	output := make(chan database.ChunkOrError)

	tx, err := q.playbook.Begin()
	if err != nil {
		return nil, err
	}

	go func() {
		defer close(output)
		defer func() { _ = tx.Rollback() }()

		chunkCh := tx.GetStreamChunks(ctx, streamID)

		for ch := range chunkCh {
			output <- ch
		}
	}()

	return output, nil
}

func (q *replayQueries) MinSequenceNumber() types.SequenceNumber {
	return types.SequenceNumber(q.minSequenceNumber.Load())
}

func (q *replayQueries) SetMinSequenceNumber(minSequenceNumber types.SequenceNumber) {
	q.minSequenceNumber.Store(int64(minSequenceNumber))
}

func (q *replayQueries) GetChunkCount() (int64, error) {
	count, err := q.playbook.UseTx(func(tx *database.PlaybookTx) (any, error) {
		return tx.GetChunkCount(q.ctx)
	})

	return count.(int64), err
}
