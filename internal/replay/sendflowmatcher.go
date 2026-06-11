package replay

import (
	"errors"

	"github.com/ivknv/netpb/internal/database"
	"github.com/zeebo/xxh3"
)

type SendFlowMatcherInterface interface {
	Match(sig database.SendFlowSignature) (*database.Chunk, error)
	Close() error
}

type SendFlowMatcher struct {
	matcherInterface   SendFlowMatcherInterface
	chunkSize          int
	currentChunkNumber int64
	sender             string
	receiver           string
	hasher             *xxh3.Hasher128
	currentChunkSize   int

	minConversationID int64

	matchingChunk *database.Chunk
}

func NewSendFlowMatcher(
	sender string,
	receiver string,
	chunkSize int,
	matcherInterface SendFlowMatcherInterface,
) *SendFlowMatcher {
	return &SendFlowMatcher{
		matcherInterface: matcherInterface,
		chunkSize:        chunkSize,
		sender:           sender,
		receiver:         receiver,
		hasher:           xxh3.New128(),
	}
}

func (m *SendFlowMatcher) Write(data []byte) (n int, err error) {
	if m.matcherInterface == nil {
		return 0, errors.New("SendFlowMatcher is not open")
	}

	if m.MatchingChunk() != nil {
		return 0, nil
	}

	offset := 0

	for offset < len(data) {
		remaining := max(m.chunkSize-m.currentChunkSize, 0)
		currentSlice := data[offset:min(len(data), offset+remaining)]

		m.hasher.Write(currentSlice)
		offset += len(currentSlice)
		m.currentChunkSize += len(currentSlice)

		if m.currentChunkSize >= m.chunkSize && offset < len(data) {
			err := m.Match(false)
			if err == nil {
				// Match was found
				return offset, nil
			}

			if !errors.Is(err, database.ErrAmbiguousFlow) {
				return offset, err
			}

			m.advance()
		}
	}

	return offset, err
}

func (m *SendFlowMatcher) Close() error {
	if err := m.matcherInterface.Close(); err != nil {
		return err
	}

	m.matcherInterface = nil

	return nil
}

func (m *SendFlowMatcher) Match(eof bool) error {
	if m.currentChunkSize > m.chunkSize || (m.currentChunkSize < m.chunkSize && !eof) {
		panic(errors.New("Invalid chunk size in SendFlowMatcher.Match()"))
	}

	hash := m.hasher.Sum128().Bytes()

	chunk, err := m.matcherInterface.Match(database.SendFlowSignature{
		MinConversationID: m.MinConversationID(),
		ChunkNumber:       m.currentChunkNumber,
		Sender:            m.sender,
		Receiver:          m.receiver,
		HashSoFar:         hash[:],
		Final:             eof,
	})

	if err != nil {
		return err
	}

	if chunk == nil {
		return ErrNoMatchingFlow
	}

	m.matchingChunk = chunk

	return nil
}

func (m *SendFlowMatcher) ResetMatch() {
	m.matchingChunk = nil
}

func (m *SendFlowMatcher) MinConversationID() int64 {
	return m.minConversationID
}

func (m *SendFlowMatcher) SetMinConversationID(minConversationID int64) {
	m.minConversationID = minConversationID
}

func (m *SendFlowMatcher) advance() {
	m.currentChunkNumber++
	m.currentChunkSize = 0
}

func (m *SendFlowMatcher) MatchingChunk() *database.Chunk {
	return m.matchingChunk
}
