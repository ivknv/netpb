package replay

import (
	"encoding/hex"
	"errors"

	"github.com/ivknv/netpb/pkg/database"
	"github.com/zeebo/xxh3"
)

// Underlying interface for matching chunks used by [OutgoingMessageMatcher].
// Attempts to find a matching chunk based on the provided signature.
// Implementation may alter the signature internally.
//
// Possible error codes:
//   - [database.ErrMessageIsAmbiguous] if there are multiple possible matches.
type OutgoingMessageMatchFunc func(sig database.OutgoingMessageSignature) (*database.Chunk, error)

// An auxiliary writer-like type for matching outgoing messages based on one or more
// chunks. Matching is done using [database.OutgoingMessageSignature], which relies on
// rolling hashes. When calling [OutgoingMessageMatcher.Write], written data is
// continuously hashed rather than buffered. When there is sufficient data to
// unambiguously match an outgoing message, [OutgoingMessageMatcher.MatchingChunk] can be
// checked for results.
type OutgoingMessageMatcher struct {
	matchFunc          OutgoingMessageMatchFunc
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

// Create a new [OutgoingMessageMatcher] instance. sender and receiver
// parameters will be part of the [database.OutgoingMessageSignature] when
// matching.
// chunkSize determines size of the chunks that will be used for matching.
// matchFunc is a function that does actual matching.
func NewOutgoingMessageMatcher(
	sender string,
	receiver string,
	label string,
	chunkSize int,
	matchFunc OutgoingMessageMatchFunc,
) *OutgoingMessageMatcher {
	return &OutgoingMessageMatcher{
		matchFunc: matchFunc,
		chunkSize: chunkSize,
		sender:    sender,
		receiver:  receiver,
		label:     label,
		hasher:    xxh3.New128(),
	}
}

// Hash incoming data. If enough data was hashed (one chunk size), this method
// will attempt to find a matching outgoing message. If there are multiple matching
// candidates, the process will continue until there is either one unambiguous
// match or there no matches at all.
//
// This method consumes only the minimum necessary amount of data. Callers must
// always check the returned number of written bytes (n), even if an error was
// returned.
//
// If match was previously found ([OutgoingMessageMatcher.MatchingChunk] is not nil),
// will do nothing.
//
// Possible errors:
//   - [ErrNoMatchingMessage] if there are definitely no matching outgoing messages.
func (m *OutgoingMessageMatcher) Write(data []byte) (n int, err error) {
	if m.matchFunc == nil {
		return 0, errors.New("OutgoingMessageMatcher is not open")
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

			if !errors.Is(err, ErrMessageIsAmbiguous) {
				return offset, err
			}

			m.advance()
		}
	}

	return offset, err
}

// Queries the database with the current accumulated hash and chunk number to
// identify which recorded message the received data belongs to.
//
// eof indicates whether this is the final chunk of the message. When true, the
// buffer may be smaller than chunkSize.
//
// It returns one of:
//   - nil if exactly one message matched (accessible via MatchingChunk).
//   - [ErrMessageIsAmbiguous] if more than one message matched.
//   - [ErrNoMatchingMessage] if no message matched.
//
// Match panics if the buffered chunk size is not equal to the chunk size the
// matcher was created with when eof is set to false.
func (m *OutgoingMessageMatcher) Match(eof bool) error {
	if m.currentChunkSize > m.chunkSize || (m.currentChunkSize < m.chunkSize && !eof) {
		panic(errors.New("invalid chunk size in OutgoingMessageMatcher.Match()"))
	}

	chunk, err := m.matchFunc(m.Signature(eof))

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
func (m *OutgoingMessageMatcher) Signature(eof bool) database.OutgoingMessageSignature {
	hash := m.hasher.Sum128().Bytes()

	return database.OutgoingMessageSignature{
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
func (m *OutgoingMessageMatcher) ResetMatch() {
	m.matchingChunk = nil
}

func (m *OutgoingMessageMatcher) MinConversationID() int64 {
	return m.minConversationID
}

func (m *OutgoingMessageMatcher) SetMinConversationID(minConversationID int64) {
	m.minConversationID = minConversationID
}

func (m *OutgoingMessageMatcher) advance() {
	m.currentChunkNumber++
	m.currentChunkSize = 0
}

// Get the matching chunk. If there was no match, returns nil.
func (m *OutgoingMessageMatcher) MatchingChunk() *database.Chunk {
	return m.matchingChunk
}
