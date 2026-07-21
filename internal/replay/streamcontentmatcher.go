package replay

import (
	"errors"

	"github.com/ivknv/netpb/internal/common"
	"github.com/ivknv/netpb/pkg/types"
	"github.com/ivknv/netpb/pkg/database"
)

var errStopWrite error = errors.New("internal sentinel")

// Underlying interface for matching chunks used by [StreamContentMatcher].
// Attempts to find a matching chunk based on the provided signature.
// Implementation may alter the signature internally.
//
// Possible error codes:
//   - [database.ErrStreamIsAmbiguous] if there are multiple possible matches.
type MatchStreamByContentFunc func(sig database.ContentSignature) (*database.Chunk, error)

// An auxiliary writer-like type for matching streams based on one or more
// chunks. Matching is done using [database.ContentSignature], which relies on
// stream-wide rolling hashes. When calling [StreamContentMatcher.WriteChunk],
// written data is continuously hashed. When there is sufficient data to
// unambiguously match a stream, [StreamContentMatcher.MatchingChunk] can be
// checked for results.
type StreamContentMatcher struct {
	matchFunc MatchStreamByContentFunc
	chunkSize int
	hasher    *common.ChunkHasher

	matchingChunk *database.Chunk
	sender        types.Sender
	receiver      types.Receiver
	signature     database.ContentSignature
}

// Create a new [StreamContentMatcher] instance. sender and receiver parameters
// will be part of the [database.ContentSignature] when matching.
// chunkSize determines size of the chunks that will be used for matching.
// matchFunc is a function that does actual matching.
func NewStreamContentMatcher(chunkSize int, matchFunc MatchStreamByContentFunc) *StreamContentMatcher {
	return &StreamContentMatcher{
		matchFunc: matchFunc,
		chunkSize: chunkSize,
		hasher:    common.NewChunkHasher(),
	}
}

// WriteChunk hashes a chunk and attempts to find a chunk with matching state
// (content hash). If there are multiple matching candidates, more chunks
// should be written for further disambiguation.
//
// If match was previously found ([StreamContentMatcher.MatchingChunk] is not nil),
// will do nothing and return the chunk.
//
// Returns the either matched chunk or nil if not match was found yet.
//
// Possible errors:
//   - [ErrNoMatchingStream] if there are definitely no matching streams.
func (m *StreamContentMatcher) WriteChunk(data []byte, endOfMsg bool) (*database.Chunk, error) {
	if m.matchFunc == nil {
		return nil, errors.New("StreamContentMatcher is closed")
	}

	if m.MatchingChunk() != nil {
		return m.MatchingChunk(), nil
	}

	err := m.hashAndMatch(data, endOfMsg)
	if err != nil && err != errStopWrite {
		return nil, err
	}

	return m.MatchingChunk(), nil
}

func (m *StreamContentMatcher) hashAndMatch(data []byte, endOfMsg bool) error {
	if len(data) > m.chunkSize || (len(data) < m.chunkSize && !endOfMsg) {
		panic(errors.New("invalid chunk size in StreamContentMatcher.hashAndMatch()"))
	}

	m.hasher.Write(common.HashableChunk{
		Sender:       m.sender,
		Receiver:     m.receiver,
		Data:         string(data),
		EndOfMessage: endOfMsg,
	})

	m.signature.HashSoFar = m.hasher.HexSum()

	err := m.Match()
	if err == nil {
		// Match was found
		return errStopWrite
	}

	if !errors.Is(err, ErrStreamIsAmbiguous) {
		return err
	}

	return nil
}

// Queries the database with the current accumulated hash to identify which
// stream the data belongs to.
//
// It returns one of:
//   - nil if exactly one message matched (accessible via MatchingChunk).
//   - [ErrStreamIsAmbiguous] if more than one stream matched.
//   - [ErrNoMatchingStream] if no stream matched.
func (m *StreamContentMatcher) Match() error {
	chunk, err := m.matchFunc(m.signature)

	if err != nil {
		if errors.Is(err, database.ErrStreamIsAmbiguous) {
			return ErrStreamIsAmbiguous
		}

		return err
	}

	if chunk == nil {
		return ErrNoMatchingStream
	}

	m.matchingChunk = chunk

	return nil
}

// Starts new message. This should be called before writing and in-between
// messages.
func (m *StreamContentMatcher) StartMessage(sender types.Sender, receiver types.Receiver) {
	m.sender = sender
	m.receiver = receiver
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
func (m *StreamContentMatcher) MinStreamID() types.StreamID {
	return m.signature.MinStreamID
}

// Set the minimum stream ID that the matcher will consider.
func (m *StreamContentMatcher) SetMinStreamID(minStreamID types.StreamID) {
	m.signature.MinStreamID = minStreamID
}

// Get the matching chunk. If there was no match, returns nil.
func (m *StreamContentMatcher) MatchingChunk() *database.Chunk {
	return m.matchingChunk
}
