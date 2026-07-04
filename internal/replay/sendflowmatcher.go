package replay

import (
	"encoding/hex"
	"errors"

	"github.com/ivknv/netpb/pkg/database"
	"github.com/zeebo/xxh3"
)

// Underlying interface for matching chunks used by [SendFlowMatcher].
// Attempts to find a matching chunk based on the provided signature.
// Implementation may alter the signature internally.
//
// Possible error codes:
//   - [database.ErrAmbiguousFlow] if there are multiple possible matches.
type SendFlowMatchFunc func(sig database.SendFlowSignature) (*database.Chunk, error)

// An auxiliary writer-like type for matching send-flows based on one or more
// chunks. Matching is done using [database.SendFlowSignature], which relies on
// rolling hashes. When calling [SendFlowMatcher.Write], written data is
// continuously hashed rather than buffered. When there is sufficient data to
// unambiguously match a send-flow, [SendFlowMatcher.MatchingChunk] can be
// checked for results.
type SendFlowMatcher struct {
	matchFunc          SendFlowMatchFunc
	chunkSize          int
	currentChunkNumber int64
	sender             string
	receiver           string
	label              string
	hasher             *xxh3.Hasher128
	currentChunkSize   int
	minConversationID  int64

	matchingChunk *database.Chunk
}

// Create a new [SendFlowMatcher] instance. sender and receiver parameters will
// be part of the [database.SendFlowSignature] when matching. chunkSize
// determines size of the chunks that will be used for matching.
// matcherInterface is an implementation of [SendFlowMatcherInterface] that
// does actual matching.
func NewSendFlowMatcher(
	sender string,
	receiver string,
	label string,
	chunkSize int,
	matchFunc SendFlowMatchFunc,
) *SendFlowMatcher {
	return &SendFlowMatcher{
		matchFunc: matchFunc,
		chunkSize: chunkSize,
		sender:    sender,
		receiver:  receiver,
		label:     label,
		hasher:    xxh3.New128(),
	}
}

// Hash incoming data. If enough data was hashed (one chunk size), this method
// will attempt to find a matching send-flow. If there are multiple matching
// candidates, the process will continue until there is either one unambiguous
// match or there no matches at all.
//
// This method consumes only the minimum necessary amount of data. Callers must
// always check the returned number of written bytes (n), even if an error was
// returned.
//
// If match was previously found ([SendFlowMatcher.MatchingChunk] is not nil),
// will do nothing.
//
// Possible errors:
//   - [ErrNoMatchingFlow] if there are definitely no matching send-flows.
func (m *SendFlowMatcher) Write(data []byte) (n int, err error) {
	if m.matchFunc == nil {
		return 0, errors.New("SendFlowMatcher is not open")
	}

	if m.MatchingChunk() != nil {
		return 0, nil
	}

	offset := 0

	for offset < len(data) {
		remaining := max(m.chunkSize-m.currentChunkSize, 0)
		currentSlice := data[offset:min(len(data), offset+remaining)]

		_, _ = m.hasher.Write(currentSlice)
		offset += len(currentSlice)
		m.currentChunkSize += len(currentSlice)

		if m.currentChunkSize >= m.chunkSize && offset < len(data) {
			err := m.Match(false)
			if err == nil {
				// Match was found
				return offset, nil
			}

			if !errors.Is(err, ErrAmbiguousFlow) {
				return offset, err
			}

			m.advance()
		}
	}

	return offset, err
}

// Queries the database with the current accumulated hash and chunk number to
// identify which recorded flow the received data belongs to.
//
// eof indicates whether this is the final chunk of the flow. When true, the
// buffer may be smaller than chunkSize.
//
// It returns one of:
//   - nil if exactly one flow matched (accessible via MatchingChunk).
//   - [ErrAmbiguousFlow] if more than one flow matched.
//   - [ErrNoMatchingFlow] if no flow matched.
//
// Match panics if the buffered chunk size is not equal to the chunk size the
// matcher was created with when eof is set to false.
func (m *SendFlowMatcher) Match(eof bool) error {
	if m.currentChunkSize > m.chunkSize || (m.currentChunkSize < m.chunkSize && !eof) {
		panic(errors.New("invalid chunk size in SendFlowMatcher.Match()"))
	}

	chunk, err := m.matchFunc(m.Signature(eof))

	if err != nil {
		if errors.Is(err, database.ErrAmbiguousFlow) {
			return ErrAmbiguousFlow
		}

		return err
	}

	if chunk == nil {
		return ErrNoMatchingFlow
	}

	m.matchingChunk = chunk

	return nil
}

// Returns the signature that can be used for running a database query.
func (m *SendFlowMatcher) Signature(eof bool) database.SendFlowSignature {
	hash := m.hasher.Sum128().Bytes()

	return database.SendFlowSignature{
		MinConversationID: m.minConversationID,
		ChunkNumber:       m.currentChunkNumber,
		Sender:            m.sender,
		Receiver:          m.receiver,
		HashSoFar:         hex.EncodeToString(hash[:]),
		Final:             eof,
		Label:             m.label,
	}
}

// Resets the currently matched chunk to nil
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

// Get the matching chunk. If there was no match, returns nil.
func (m *SendFlowMatcher) MatchingChunk() *database.Chunk {
	return m.matchingChunk
}
