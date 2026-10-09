package replay

import (
	"sync"

	"github.com/ivknv/netpb/internal/replay/broker"
	"github.com/ivknv/netpb/internal/replay/stalldeadline"
	"github.com/ivknv/netpb/pkg/types"
)

// ConversationReplay manages the conversation replay's state. It provides an
// entry point for replaying its individual streams.
type ConversationReplay struct {
	mutex  sync.Mutex
	slots  map[types.Slot]*StreamReplay
	isOver bool

	config ConversationReplayConfig
	deps   ConversationReplayDeps
}

// ConversationReplayDeps groups dependencies for [ConversationReplay].
type ConversationReplayDeps struct {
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

// ConversationReplayConfig groups key static properties for [ConversationReplay].
type ConversationReplayConfig struct {
	ReplayID   types.ConversationReplayID // Conversation replay's ID
	ChunkSize  int                        // Chunk size
	AgentRole  types.AgentRole            // Agent's role in the replay
	ServerRole types.ServerRole           // Server's role in the replay
}

// NewConversationReplay creates a new [ConversationReplay] instance.
func NewConversationReplay(
	config ConversationReplayConfig,
	deps ConversationReplayDeps,
) *ConversationReplay {
	return &ConversationReplay{
		config: config,
		deps:   deps,
		slots:  make(map[types.Slot]*StreamReplay),
	}
}

// Abandon abandons the underlying broker subscriber handle. This should only be
// used to clean up unreachable broker state due to failed speculative probes.
// Otherwise, calling this method may result in panics.
func (cr *ConversationReplay) Abandon() {
	cr.mutex.Lock()
	defer cr.mutex.Unlock()

	cr.deps.Subscriber.Abandon()
}

// Config returns the conversation replay's config.
func (cr *ConversationReplay) Config() ConversationReplayConfig {
	return cr.config
}

// IsOver returns true if the conversation replay is over (chunk with
// EndOfConversation has been processed), false otherwise.
func (cr *ConversationReplay) IsOver() bool {
	cr.mutex.Lock()
	defer cr.mutex.Unlock()

	return cr.isOver
}

// GetOrMakeStreamReplay creates a new [StreamReplay] instance or returns an
// existing one for the given slot.
func (cr *ConversationReplay) GetOrMakeStreamReplay(slot types.Slot) *StreamReplay {
	cr.mutex.Lock()
	defer cr.mutex.Unlock()

	streamReplay, ok := cr.slots[slot]
	if !ok {
		streamReplay = NewStreamReplay(
			StreamReplayConfig{
				ReplayID:   cr.config.ReplayID,
				Slot:       slot,
				ChunkSize:  cr.config.ChunkSize,
				AgentRole:  cr.config.AgentRole,
				ServerRole: cr.config.ServerRole,
			},
			StreamReplayDeps{
				Subscriber:        cr.deps.Subscriber,
				AckChunkCallback:  cr.deps.AckChunkCallback,
				StallDeadline:     cr.deps.StallDeadline,
				OnConversationEnd: cr.setOver,
			},
		)
		cr.slots[slot] = streamReplay
	}

	return streamReplay
}

// GetStreamReplay returns an existing [StreamReplay] instance if it exists or
// nil otherwise for the given slot.
func (cr *ConversationReplay) GetStreamReplay(slot types.Slot) *StreamReplay {
	cr.mutex.Lock()
	defer cr.mutex.Unlock()

	return cr.slots[slot]
}

func (cr *ConversationReplay) setOver() {
	cr.mutex.Lock()
	defer cr.mutex.Unlock()

	cr.isOver = true
}
