package internal

import (
	"slices"
	"sync"

	"github.com/ivknv/netpb/pkg/database"
	"github.com/ivknv/netpb/pkg/types"
)

// HedgeHelper is responsible for notifying [Subscriber] when the chunk that
// the subscriber is waiting for might no longer be reachable and a new query
// must be executed to see if there's another matching chunk that can still be
// delivered.
type HedgeHelper struct {
	mutex sync.Mutex

	seqNumSubs         map[types.SequenceNumber]map[types.ConversationReplayID]chan struct{}
	sequenceNumbers    []types.SequenceNumber
	lastSequenceNumber types.SequenceNumber
}

// NewHedgeHelper creates a new instance of [HedgeHelper].
func NewHedgeHelper() *HedgeHelper {
	return &HedgeHelper{
		seqNumSubs: make(map[types.SequenceNumber]map[types.ConversationReplayID]chan struct{}),
	}
}

// Subscribe subscribes the given [Subscriber] associated with the provided
// replay ID for a notification on the specified sequence number. If the helper
// finds out that the chunk with this sequence number might not be reachable
// (because it has already been consumed), it will close the returned channel.
func (h *HedgeHelper) Subscribe(
	sequenceNumber types.SequenceNumber,
	replayID types.ConversationReplayID,
) <-chan struct{} {
	h.mutex.Lock()
	defer h.mutex.Unlock()

	if sequenceNumber <= h.lastSequenceNumber {
		expirationCh := make(chan struct{})
		close(expirationCh)
		return expirationCh
	}

	seqNumSub, ok := h.seqNumSubs[sequenceNumber]
	if !ok {
		seqNumSub = make(map[types.ConversationReplayID]chan struct{})
		h.seqNumSubs[sequenceNumber] = seqNumSub
	}

	expirationCh, ok := seqNumSub[replayID]
	if !ok {
		expirationCh = make(chan struct{})
		seqNumSub[replayID] = expirationCh

		idx, found := slices.BinarySearch(h.sequenceNumbers, sequenceNumber)
		if !found {
			h.sequenceNumbers = slices.Insert(h.sequenceNumbers, idx, sequenceNumber)
		}
	}

	return expirationCh
}

// Unsubscribe cancels the subscription on the specified sequence number for the
// [Subscriber] with the provided replay ID.
func (h *HedgeHelper) Unsubscribe(sequenceNumber types.SequenceNumber, replayID types.ConversationReplayID) {
	h.mutex.Lock()
	defer h.mutex.Unlock()

	seqNumSub, ok := h.seqNumSubs[sequenceNumber]
	if !ok {
		return
	}

	ch, ok := seqNumSub[replayID]
	if ok {
		close(ch)
	}

	delete(seqNumSub, replayID)

	if len(seqNumSub) == 0 {
		delete(h.seqNumSubs, sequenceNumber)

		idx, found := slices.BinarySearch(h.sequenceNumbers, sequenceNumber)
		if found {
			h.sequenceNumbers = slices.Delete(h.sequenceNumbers, idx, idx+1)
		}
	}
}

// OnChunkSent is a callback that should be called by [ChunkBroker] whenever a
// chunk is successfully sent. It triggers notifications for affected
// subscribers.
//
// Note: it's assumed that chunks are sent in strict sequential order, (sorted
// in ascending order by chunk sequence numbers). If a chunk's sequence number
// is less than or equal to [HedgeHelper.LastSequenceNumber], it will be
// ignored.
func (h *HedgeHelper) OnChunkSent(chunk *database.Chunk) {
	h.mutex.Lock()
	defer h.mutex.Unlock()

	if h.lastSequenceNumber >= chunk.SequenceNumber {
		return
	}

	h.lastSequenceNumber = chunk.SequenceNumber
	lastIdxToDelete := -1

	for i, seqNum := range h.sequenceNumbers {
		if seqNum <= h.lastSequenceNumber {
			for _, expirationCh := range h.seqNumSubs[seqNum] {
				close(expirationCh)
			}

			delete(h.seqNumSubs, seqNum)

			lastIdxToDelete = i
		} else {
			break
		}
	}

	if lastIdxToDelete >= 0 {
		h.sequenceNumbers = slices.Delete(h.sequenceNumbers, 0, lastIdxToDelete+1)
	}
}

// LastSequenceNumber returns the last sent sequence number. Subscriptions to
// all chunks with sequence number lower than this value will instantly expire.
func (h *HedgeHelper) LastSequenceNumber() types.SequenceNumber {
	h.mutex.Lock()
	defer h.mutex.Unlock()

	return h.lastSequenceNumber
}

// TotalSubscriptions returns the total number of currently active subscriptions.
func (h *HedgeHelper) TotalSubscriptions() int {
	h.mutex.Lock()
	defer h.mutex.Unlock()

	total := 0

	for _, seqNumSub := range h.seqNumSubs {
		total += len(seqNumSub)
	}

	return total
}
