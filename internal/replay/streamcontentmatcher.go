package replay

import (
	"bytes"
	"encoding/hex"
	"errors"

	"github.com/ivknv/netpb/internal/hasher"
	"github.com/ivknv/netpb/pkg/database"
)

// Underlying interface for matching chunks used by [StreamContentMatcher].
// Attempts to find a matching chunk based on the provided signature.
// Implementation may alter the signature internally.
//
// Possible error codes:
//   - [database.ErrMessageIsAmbiguous] if there are multiple possible matches.
type MatchStreamByContentFunc func(sig database.ContentSignature) (*database.Chunk, error)

// An auxiliary writer-like type for matching streams based on one or
// more chunks. Matching is done using [database.ContentSignature], which
// relies on stream-wide rolling hashes. When calling
// [StreamContentMatcher.Write], written data is continuously hashed. When
// there is sufficient data to unambiguously match a stream,
// [StreamContentMatcher.MatchingChunk] can be checked for results.
type StreamContentMatcher struct {
	matchFunc          MatchStreamByContentFunc
	chunkSize          int
	currentChunkNumber int64
	hasher             *hasher.ChunkHasher

	buffer        bytes.Buffer
	matchingChunk *database.Chunk
	sender        string
	receiver      string
	signature     database.ContentSignature
}

// Create a new [StreamContentMatcher] instance. sender and receiver parameters
// will be part of the [database.ContentSignature] when matching.
// chunkSize determines size of the chunks that will be used for matching.
// matchFunc is a function that does actual matching.
func NewStreamContentMatcher(
	sender string,
	receiver string,
	chunkSize int,
	matchFunc MatchStreamByContentFunc,
) *StreamContentMatcher {
	return &StreamContentMatcher{
		matchFunc: matchFunc,
		chunkSize: chunkSize,
		hasher:    hasher.NewChunkHasher(),
		sender:    sender,
		receiver:  receiver,
	}
}

// Hash incoming data. If enough data was hashed (one chunk size), this method
// will attempt to find a chunk with matching state (content hash). If there
// are multiple matching candidates, the process will continue until there is
// either one unambiguous match or there no matches at all.
//
// This method consumes only the minimum necessary amount of data. Callers must
// always check the returned number of written bytes (n), even if an error was
// returned.
//
// If match was previously found ([StreamContentMatcher.MatchingChunk] is not nil),
// will do nothing.
//
// Possible errors:
//   - [ErrNoMatchingMessage] if there are definitely no matching outgoing messages.
func (m *StreamContentMatcher) Write(data []byte) (n int, err error) {
	if m.matchFunc == nil {
		return 0, errors.New("StreamContentMatcher is not open")
	}

	if m.MatchingChunk() != nil {
		return 0, nil
	}

	offset := 0

	for offset < len(data) {
		remaining := max(m.chunkSize-m.buffer.Len(), 0)
		currentSlice := data[offset:min(len(data), offset+remaining)]

		m.buffer.Write(currentSlice)
		offset += len(currentSlice)

		if m.buffer.Len() >= m.chunkSize && offset < len(data) {
			matchFound, err := m.hashAndMatch(false)
			if matchFound {
				// Match was found
				return offset, nil
			}

			if err != nil {
				return offset, err
			}
		}
	}

	return offset, err
}

func (m *StreamContentMatcher) hashAndMatch(endOfMsg bool) (bool, error) {
	if m.buffer.Len() > m.chunkSize || (m.buffer.Len() < m.chunkSize && !endOfMsg) {
		panic(errors.New("invalid chunk size in StreamContentMatcher.hashAndMatch()"))
	}

	m.hasher.Write(database.Chunk{
		ChunkNumber:  m.currentChunkNumber,
		Sender:       m.sender,
		Receiver:     m.receiver,
		Data:         m.buffer.String(),
		EndOfMessage: endOfMsg,
	})

	m.signature.HashSoFar = hex.EncodeToString(m.hasher.Sum(nil))
	m.buffer.Reset()

	err := m.Match()
	if err == nil {
		// Match was found
		return true, nil
	}

	if !errors.Is(err, ErrMessageIsAmbiguous) {
		return false, err
	}

	m.currentChunkNumber++

	return false, nil
}

func (m *StreamContentMatcher) FinalizeWrite() error {
	matchFound, err := m.hashAndMatch(true)

	if err == nil && !matchFound {
		panic(errors.New("StreamContentMatcher.FinalizeWrite(): got no error but no match either"))
	}

	return err
}

// Queries the database with the current accumulated hash to identify which
// stream the data belongs to.
//
// It returns one of:
//   - nil if exactly one message matched (accessible via MatchingChunk).
//   - [ErrMessageIsAmbiguous] if more than one message matched.
//   - [ErrNoMatchingMessage] if no message matched.
func (m *StreamContentMatcher) Match() error {
	chunk, err := m.matchFunc(m.signature)

	if err != nil {
		if errors.Is(err, database.ErrMessageIsAmbiguous) {
			return ErrMessageIsAmbiguous
		}

		return err
	}

	if chunk == nil {
		return ErrNoMatchingMessage
	}

	m.matchingChunk = chunk

	return nil
}

// Returns the signature that can be used for running a database query.
func (m *StreamContentMatcher) Signature() database.ContentSignature {
	return m.signature
}

// Resets the currently matched chunk to nil
func (m *StreamContentMatcher) ResetMatch() {
	m.matchingChunk = nil
}

// Get the minimum stream ID that the matcher will consider.
func (m *StreamContentMatcher) MinStreamID() int64 {
	return m.signature.MinStreamID
}

// Set the minimum stream ID that the matcher will consider.
func (m *StreamContentMatcher) SetMinStreamID(minStreamID int64) {
	m.signature.MinStreamID = minStreamID
}

// Get the matching chunk. If there was no match, returns nil.
func (m *StreamContentMatcher) MatchingChunk() *database.Chunk {
	return m.matchingChunk
}
