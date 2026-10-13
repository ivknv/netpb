package replay

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/ivknv/netpb/internal/common"
	"github.com/ivknv/netpb/internal/replay/broker"
	"github.com/ivknv/netpb/internal/replay/stalldeadline"
	"github.com/ivknv/netpb/pkg/types"
)

// StreamReplay manages the replay of a single bidirectional stream.
//
// A stream alternates between outgoing messages (agent to server) and
// incoming messages (server to agent). Callers use [StreamReplay.ReadMessage]
// and [StreamReplay.WriteMessage] to read/write messages.
//
// Concurrent use of [StreamReplay] does not make sense (except for
// [StreamReplay.ReaderStatus]) and will likely lead to errors but will not
// lead to undefined behavior.
type StreamReplay struct {
	config StreamReplayConfig
	deps   StreamReplayDeps

	mutex       sync.Mutex
	writerState *messageReplayWriterState
	readerState *messageReplayReaderState
	hash        string

	readerMsgPosition  atomic.Int64
	readerEndOfMessage atomic.Bool
}

// StreamReplayDeps groups dependencies for [StreamReplay].
type StreamReplayDeps struct {
	// Subscriber is an instance of [broker.Subscriber] that will be used for
	// interacting with the chunk broker that drives the actual replay.
	Subscriber broker.Subscriber

	// AckChunkCallback is a callback function that will be called every time
	// a chunk is fully processed by the [StreamReplay] instance.
	AckChunkCallback func(types.SequenceNumber)

	// OnConversationEnd is a callback function that will be called when a
	// chunk with EndOfConversation=true is encountered.
	OnConversationEnd func()

	// StallDeadline is deadline that is used to detect stalling (when there's
	// no progress).
	StallDeadline *stalldeadline.StallDeadline
}

// StreamReplayConfig groups key static properties for [StreamReplay].
type StreamReplayConfig struct {
	ReplayID   types.ConversationReplayID // Associated conversation replay's ID
	Slot       types.Slot                 // Stream's slot number
	ChunkSize  int                        // Chunk size
	AgentRole  types.AgentRole            // Agent's role in the replay
	ServerRole types.ServerRole           // Server's role in the replay
}

// ReaderStatus provides status information about the stream replay's current
// reader's state.
type ReaderStatus struct {
	EndOfMessage bool  // If true, the reader has hit an EndOfMessage
	Position     int64 // Current reader's position within the message
}

// NewStreamReplay creates a new stream replay instance.
func NewStreamReplay(config StreamReplayConfig, deps StreamReplayDeps) *StreamReplay {
	return &StreamReplay{
		config: config,
		deps:   deps,
	}
}

// ReadMessage begins reading the next incoming message replay and returns the
// associated [MessageReplayReader] instance. If the previous message has not
// been fully read, returns the old reader instance instead.
//
// queryDelay specifies the query delay that the new reader instance will use.
// ctx is the context that will be used by the reader.
//
// Possible errors:
//   - [ErrChunkMismatch] - there's an unfinished outgoing message (writer is still active).
func (r *StreamReplay) ReadMessage(
	ctx context.Context,
	queryDelay time.Duration,
) (*MessageReplayReader, error) {
	r.mutex.Lock()
	defer r.mutex.Unlock()

	if r.writerState != nil {
		return nil, fmt.Errorf(
			"%w: attempt to read message while a writer is active on the same stream",
			&ChunkMismatchError{
				ReplayID:     r.config.ReplayID,
				Slot:         r.config.Slot,
				Sender:       types.Sender(r.config.ServerRole),
				Receiver:     types.Receiver(r.config.AgentRole),
				PreviousHash: r.hash,
			},
		)
	}

	if r.readerState == nil {
		r.readerState = &messageReplayReaderState{parent: r}
		r.readerMsgPosition.Store(0)
		r.readerEndOfMessage.Store(false)
	}

	reader := &MessageReplayReader{ctx: ctx, queryDelay: queryDelay, state: r.readerState}
	return reader, nil
}

// ReaderStatus returns status information about the current stream replay's
// reader. This method does not block.
func (r *StreamReplay) ReaderStatus() ReaderStatus {
	return ReaderStatus{
		EndOfMessage: r.readerEndOfMessage.Load(),
		Position:     r.readerMsgPosition.Load(),
	}
}

// WriteMessage begins writing the next outgoing message in the replay and
// returns the associated [MessageReplayWriter] instance. If the previous
// message has not been fully written, returns the old writer instance
// instead.
//
// endOfStream and endOfConversation specify the corresponding flags for the
// message. queryDelay specifies the query delay that the new writer instance
// will use.
//
// Possible errors:
//   - [ErrChunkMismatch] - there's an unfinished incoming message (reader is still active).
func (r *StreamReplay) WriteMessage(
	ctx context.Context,
	endOfStream bool,
	endOfConversation bool,
	queryDelay time.Duration,
) (*MessageReplayWriter, error) {
	r.mutex.Lock()
	defer r.mutex.Unlock()

	if r.readerState != nil {
		return nil, fmt.Errorf(
			"%w: attempt to write message while a reader is active on the same stream",
			&ChunkMismatchError{
				ReplayID:     r.config.ReplayID,
				Slot:         r.config.Slot,
				Sender:       types.Sender(r.config.AgentRole),
				Receiver:     types.Receiver(r.config.ServerRole),
				PreviousHash: r.hash,
			},
		)
	}

	if r.writerState == nil {
		r.readerEndOfMessage.Store(false)
		r.readerMsgPosition.Store(0)

		r.writerState = &messageReplayWriterState{
			parent:            r,
			endOfStream:       endOfStream,
			endOfConversation: endOfConversation,
			accumulator:       common.NewChunkAccumulator(r.config.ChunkSize),
		}
	} else if r.writerState.endOfStream != endOfStream || r.writerState.endOfConversation != endOfConversation {
		return nil, fmt.Errorf(
			"%w: inconsistent parameters for StreamReplay.WriteMessage(), don't match existing writer",
			&ChunkMismatchError{
				ReplayID:     r.config.ReplayID,
				Slot:         r.config.Slot,
				Sender:       types.Sender(r.config.AgentRole),
				Receiver:     types.Receiver(r.config.ServerRole),
				PreviousHash: r.hash,
			},
		)
	}

	writer := &MessageReplayWriter{ctx: ctx, queryDelay: queryDelay, state: r.writerState}
	return writer, nil
}
