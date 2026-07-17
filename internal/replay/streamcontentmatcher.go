package replay

import (
	"encoding/hex"
	"errors"

	"github.com/ivknv/netpb/internal/common"
	"github.com/ivknv/netpb/internal/hasher"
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

	accumulator   *common.ChunkAccumulator
	matchingChunk *database.Chunk
	sender        string
	receiver      string
	signature     database.ContentSignature
}

// Create a new [StreamContentMatcher] instance. sender and receiver parameters
// will be part of the [database.ContentSignature] when matching.
// chunkSize determines size of the chunks that will be used for matching.
// matchFunc is a function that does actual matching.
func NewStreamContentMatcher(chunkSize int, matchFunc MatchStreamByContentFunc) *StreamContentMatcher {
	m := StreamContentMatcher{
		matchFunc: matchFunc,
		chunkSize: chunkSize,
		hasher:    hasher.NewChunkHasher(),
	}
	m.accumulator = common.NewChunkAccumulator(chunkSize, m.hashAndMatch)
	return &m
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
//   - [ErrNoMatchingStream] if there are definitely no matching streams.
func (m *StreamContentMatcher) Write(data []byte) (n int, err error) {
	if m.matchFunc == nil {
		return 0, errors.New("StreamContentMatcher is closed")
	}

	if m.MatchingChunk() != nil {
		return 0, nil
	}

	n, err = m.accumulator.Write(data)
	if errors.Is(err, errStopWrite) {
		// Match was found
		return n, nil
	}

	return n, err
}

func (m *StreamContentMatcher) hashAndMatch(data []byte, endOfMsg bool) error {
	if len(data) > m.chunkSize || (len(data) < m.chunkSize && !endOfMsg) {
		panic(errors.New("invalid chunk size in StreamContentMatcher.hashAndMatch()"))
	}

	m.hasher.Write(database.Chunk{
		ChunkNumber:  m.currentChunkNumber,
		Sender:       m.sender,
		Receiver:     m.receiver,
		Data:         string(data),
		EndOfMessage: endOfMsg,
	})

	m.signature.HashSoFar = hex.EncodeToString(m.hasher.Sum(nil))

	err := m.Match()
	if err == nil {
		// Match was found
		return errStopWrite
	}

	if !errors.Is(err, ErrStreamIsAmbiguous) {
		return err
	}

	m.currentChunkNumber++

	return nil
}

// Finish writing the current message. Must be called after reaching the end of
// message.
//
// Possible errors:
//   - [ErrNoMatchingStream] if there are definitely no matching streams.
func (m *StreamContentMatcher) FinalizeMessage() error {
	err := m.accumulator.Finalize()
	if errors.Is(err, errStopWrite) {
		return nil
	}

	return err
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
func (m *StreamContentMatcher) StartMessage(sender string, receiver string) {
	if len(m.accumulator.CurrentChunk()) != 0 {
		panic(errors.New("StreamContentMatcher.StartMessage(): buffer is not empty"))
	}

	m.sender = sender
	m.receiver = receiver
	m.currentChunkNumber = 0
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
