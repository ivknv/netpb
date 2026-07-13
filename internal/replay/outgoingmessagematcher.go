package replay

import (
	"bytes"
	"encoding/hex"
	"errors"

	"github.com/ivknv/netpb/internal/hasher"
	"github.com/ivknv/netpb/pkg/database"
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
	hasher             *hasher.ChunkHasher

	buffer        bytes.Buffer
	matchingChunk *database.Chunk
	signature     database.OutgoingMessageSignature
}

// Create a new [OutgoingMessageMatcher] instance. sender and receiver
// parameters will be part of the [database.OutgoingMessageSignature] when
// matching.
// chunkSize determines size of the chunks that will be used for matching.
// matchFunc is a function that does actual matching.
func NewOutgoingMessageMatcher(
	sender string,
	receiver string,
	chunkSize int,
	matchFunc OutgoingMessageMatchFunc,
) *OutgoingMessageMatcher {
	return &OutgoingMessageMatcher{
		matchFunc: matchFunc,
		chunkSize: chunkSize,
		hasher:    hasher.NewChunkHasher(),
		signature: database.OutgoingMessageSignature{
			Sender:   sender,
			Receiver: receiver,
		},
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
		remaining := max(m.chunkSize-m.buffer.Len(), 0)
		currentSlice := data[offset:min(len(data), offset+remaining)]

		m.buffer.Write(currentSlice)
		offset += len(currentSlice)

		if m.buffer.Len() > m.chunkSize || (m.buffer.Len() == m.chunkSize && offset < len(data)) {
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

func (m *OutgoingMessageMatcher) hashAndMatch(endOfMsg bool) (bool, error) {
	m.hasher.Write(database.Chunk{
		ChunkNumber:  m.currentChunkNumber,
		Sender:       m.signature.Sender,
		Receiver:     m.signature.Receiver,
		Data:         string(m.buffer.Bytes()),
		EndOfMessage: endOfMsg,
	})
	m.updateSignature(endOfMsg)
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

func (m *OutgoingMessageMatcher) FinalizeWrite() error {
	matchFound, err := m.hashAndMatch(true)

	if err == nil && !matchFound {
		panic(errors.New("OutgoingMessageMatcher.FinalizeWrite(): got no error but no match either"))
	}

	return err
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
func (m *OutgoingMessageMatcher) Match() error {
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

func (m *OutgoingMessageMatcher) updateSignature(eof bool) {
	if m.buffer.Len() > m.chunkSize || (m.buffer.Len() < m.chunkSize && !eof) {
		panic(errors.New("invalid chunk size in OutgoingMessageMatcher.Match()"))
	}

	m.signature.ChunkNumber = m.currentChunkNumber
	m.signature.HashSoFar = hex.EncodeToString(m.hasher.Sum(nil))
	m.signature.EndOfMessage = eof
}

// Returns the signature that can be used for running a database query.
func (m *OutgoingMessageMatcher) Signature() database.OutgoingMessageSignature {
	return m.signature
}

// Resets the currently matched chunk to nil
func (m *OutgoingMessageMatcher) ResetMatch() {
	m.matchingChunk = nil
}

func (m *OutgoingMessageMatcher) MinStreamID() int64 {
	return m.signature.MinStreamID
}

func (m *OutgoingMessageMatcher) SetMinStreamID(minStreamID int64) {
	m.signature.MinStreamID = minStreamID
}

// Get the matching chunk. If there was no match, returns nil.
func (m *OutgoingMessageMatcher) MatchingChunk() *database.Chunk {
	return m.matchingChunk
}
