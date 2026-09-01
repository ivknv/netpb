package broker

import (
	"context"
	"errors"
	"iter"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/ivknv/netpb/pkg/database"
	"github.com/ivknv/netpb/pkg/types"
)

func TestChunkBrokerSendAfterRecv(t *testing.T) {
	broker := NewChunkBroker(nil, nil)
	broker.SetSwitchingEnabled(false)

	pub, sub := broker.Publisher(), broker.NewSubscriber()
	defer sub.Close()

	slot := types.Slot(0)

	chunk1 := database.Chunk{
		StreamID:     1,
		MsgNumber:    0,
		ChunkNumber:  0,
		Slot:         slot,
		Data:         "first",
		HashSoFar:    "s1",
		PreviousHash: "",
		Sender:       "S",
		Receiver:     "R",
	}
	chunk2 := database.Chunk{
		StreamID:     1,
		MsgNumber:    0,
		ChunkNumber:  1,
		Slot:         slot,
		Data:         "second",
		HashSoFar:    "s2",
		PreviousHash: "s1",
		Sender:       "S",
		Receiver:     "R",
	}

	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()

	wg := sync.WaitGroup{}
	defer wg.Wait()

	wg.Go(func() {
		for _, want := range []database.Chunk{chunk1, chunk2} {
			receivedChunk, err := sub.RecvChunk(
				ctx,
				SubscriptionTrigger{StreamHash: want.HashSoFar, Slot: want.Slot},
				0,
			)
			if err != nil {
				t.Errorf("RecvChunk failed: %v", err)
				return
			}
			if !receivedChunk.Equal(want) {
				t.Errorf("received chunk mismatch: got %+v, want %+v", receivedChunk, want)
			}
		}
	})

	for _, want := range []database.Chunk{chunk1, chunk2} {
		for broker.TotalSubscriptions() < 1 {
			time.Sleep(1 * time.Millisecond)
		}

		if err := pub.SendChunk(ctx, want); err != nil {
			t.Fatalf("SendChunk failed: %v", err)
		}
	}

	if subCount := broker.TotalSubscriptions(); subCount != 0 {
		t.Fatalf("expected 0 total subscriptions at the end, got %v instead", subCount)
	}
}

func TestChunkBrokerSendBeforeRecv(t *testing.T) {
	broker := NewChunkBroker(nil, nil)
	broker.SetSwitchingEnabled(false)

	pub, sub := broker.Publisher(), broker.NewSubscriber()
	defer sub.Close()

	chunk := database.Chunk{
		SequenceNumber: 1,
		StreamID:       1,
		Slot:           3,
		MsgNumber:      0,
		ChunkNumber:    0,
		Data:           "first",
		HashSoFar:      "s1",
		PreviousHash:   "",
		Sender:         "S",
		Receiver:       "R",
	}

	wg := sync.WaitGroup{}
	defer wg.Wait()

	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()

	wg.Go(func() {
		if err := pub.SendChunk(ctx, chunk); err != nil {
			t.Errorf("SendChunk failed: %v", err)
		}
	})

	for !broker.HasBufferedChunk() {
		time.Sleep(1 * time.Millisecond)
	}

	receivedChunk, err := sub.RecvChunk(
		ctx,
		SubscriptionTrigger{StreamHash: chunk.HashSoFar, Slot: chunk.Slot},
		0,
	)
	if err != nil {
		t.Fatalf("RecvChunk failed: %v", err)
	}
	if !receivedChunk.Equal(chunk) {
		t.Errorf("received chunk mismatch: got %+v, want %+v", receivedChunk, chunk)
	}

	if subCount := broker.TotalSubscriptions(); subCount != 0 {
		t.Fatalf("expected 0 total subscriptions at the end, got %v instead", subCount)
	}
}

func TestChunkBrokerPredicates(t *testing.T) {
	slot := types.Slot(4)

	chunkA := database.Chunk{
		SequenceNumber: 1,
		StreamID:       1,
		Slot:           slot,
		Data:           "A",
		HashSoFar:      "sA",
		PreviousHash:   "",
		Sender:         "SA",
		Receiver:       "RA",
		MsgNumber:      0,
		ChunkNumber:    0,
	}
	chunkB := database.Chunk{
		SequenceNumber: 2,
		StreamID:       2,
		Slot:           slot,
		Data:           "B",
		HashSoFar:      "sB",
		PreviousHash:   "",
		Sender:         "SB",
		Receiver:       "RB",
		MsgNumber:      0,
		ChunkNumber:    0,
	}

	chunkC := database.Chunk{
		SequenceNumber: 3,
		StreamID:       1,
		Slot:           slot,
		Data:           "C",
		HashSoFar:      "sC",
		PreviousHash:   "sA",
		Sender:         "SC",
		Receiver:       "RC",
		MsgNumber:      0,
		ChunkNumber:    1,
	}

	chunkD := database.Chunk{
		SequenceNumber: 4,
		StreamID:       2,
		Slot:           slot,
		Data:           "D",
		HashSoFar:      "sD",
		PreviousHash:   "sB",
		Sender:         "SD",
		Receiver:       "RD",
		MsgNumber:      0,
		ChunkNumber:    1,
	}

	broker := NewChunkBroker(nil, nil)
	broker.SetSwitchingEnabled(false)

	pub := broker.Publisher()
	sub1 := broker.NewSubscriber()
	sub2 := broker.NewSubscriber()

	defer sub1.Close()
	defer sub2.Close()

	wg := sync.WaitGroup{}
	defer wg.Wait()

	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()

	specs := []struct {
		sub      Subscriber
		chunks   []database.Chunk
		triggers []SubscriptionTrigger
	}{
		{
			sub1,
			[]database.Chunk{chunkB, chunkD},
			[]SubscriptionTrigger{
				{StreamHash: "sB", Slot: slot},
				{Sender: "SD", Receiver: "RD", MsgNumber: 0, ChunkNumber: 1, Slot: slot},
			},
		},
		{
			sub2,
			[]database.Chunk{chunkA, chunkC},
			[]SubscriptionTrigger{
				{StreamHash: "sA", Slot: slot},
				{Sender: "SC", Receiver: "RC", MsgNumber: 0, ChunkNumber: 1, Slot: slot},
			},
		},
	}

	for i, spec := range specs {
		wg.Go(func() {
			for j := range spec.chunks {
				want := spec.chunks[j]
				trigger := spec.triggers[j]

				receivedChunk, err := spec.sub.RecvChunk(ctx, trigger, 0)
				if err != nil {
					t.Errorf("RecvChunk failed (%v, %v): %v", i, j, err)
					return
				}
				if !receivedChunk.Equal(want) {
					t.Errorf("received chunk mismatch: got %+v, want %+v", receivedChunk, want)
					return
				}
			}
		})

		for broker.TotalSubscriptions() < i+1 {
			time.Sleep(1 * time.Millisecond)
		}
	}

	for i, chunk := range []database.Chunk{chunkA, chunkC, chunkB, chunkD} {
		if err := pub.SendChunk(ctx, chunk); err != nil {
			t.Fatalf("SendChunk failed (%v): %v", i, err)
		}
	}

	if subCount := broker.TotalSubscriptions(); subCount != 0 {
		t.Fatalf("expected 0 total subscriptions at the end, got %v instead", subCount)
	}
}

func TestChunkBrokerSlots(t *testing.T) {
	slotA := types.Slot(0)
	slotB := types.Slot(1)

	chunkA := database.Chunk{
		SequenceNumber: 1,
		StreamID:       1,
		MsgNumber:      0,
		ChunkNumber:    0,
		Slot:           slotA,
		Data:           "A",
		HashSoFar:      "sA",
		PreviousHash:   "",
		Sender:         "S",
		Receiver:       "R",
	}
	chunkB := database.Chunk{
		SequenceNumber: 2,
		StreamID:       2,
		MsgNumber:      0,
		ChunkNumber:    0,
		Slot:           slotB,
		Data:           "B",
		HashSoFar:      "sB",
		PreviousHash:   "",
		Sender:         "S",
		Receiver:       "R",
	}

	broker := NewChunkBroker(nil, nil)
	broker.SetSwitchingEnabled(false)

	pub := broker.Publisher()
	sub1 := broker.NewSubscriber()
	sub2 := broker.NewSubscriber()

	defer sub1.Close()
	defer sub2.Close()

	wg := sync.WaitGroup{}
	defer wg.Wait()

	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()

	specs := []struct {
		sub  Subscriber
		want database.Chunk
	}{
		{sub1, chunkA},
		{sub2, chunkB},
	}

	for _, spec := range specs {
		wg.Go(func() {
			receivedChunk, err := spec.sub.RecvChunk(
				ctx,
				SubscriptionTrigger{Sender: "S", Receiver: "R", MsgNumber: 0, ChunkNumber: 0, Slot: spec.want.Slot},
				0,
			)
			if err != nil {
				t.Errorf("RecvChunk failed: %v", err)
				return
			}
			if !receivedChunk.Equal(spec.want) {
				t.Errorf("received chunk mismatch: got %+v, want %+v", receivedChunk, spec.want)
			}
		})
	}

	for broker.TotalSubscriptions() < len(specs) {
		time.Sleep(1 * time.Millisecond)
	}

	for _, chunk := range []database.Chunk{chunkA, chunkB} {
		if err := pub.SendChunk(ctx, chunk); err != nil {
			t.Fatalf("SendChunk failed: %v", err)
		}
	}

	if subCount := broker.TotalSubscriptions(); subCount != 0 {
		t.Fatalf("expected 0 total subscriptions at the end, got %v instead", subCount)
	}
}

func TestChunkBrokerNoSubscription(t *testing.T) {
	broker := NewChunkBroker(nil, nil)
	broker.SetSwitchingEnabled(false)
	pub := broker.Publisher()

	chunk := database.Chunk{
		StreamID:     1,
		MsgNumber:    0,
		ChunkNumber:  0,
		Slot:         0,
		Data:         "first",
		HashSoFar:    "s1",
		PreviousHash: "",
		Sender:       "S",
		Receiver:     "R",
	}

	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()

	err := pub.SendChunk(ctx, chunk)
	if err == nil {
		t.Errorf("SendChunk succeeded without any subscriptions")
	}

	if !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("SendChunk: expected err=%v, got %v instead", context.DeadlineExceeded, err)
	}
}

func TestChunkBrokerNoMatchingSubscription(t *testing.T) {
	broker := NewChunkBroker(nil, nil)
	broker.SetSwitchingEnabled(false)
	pub := broker.Publisher()

	subs := []Subscriber{}

	for range 3 {
		sub := broker.NewSubscriber()
		defer sub.Close()
		subs = append(subs, sub)
	}

	wg := sync.WaitGroup{}
	defer wg.Wait()

	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()

	slot := types.Slot(9)

	setupChunk := database.Chunk{
		SequenceNumber: 1,
		StreamID:       1,
		MsgNumber:      0,
		ChunkNumber:    0,
		Slot:           slot,
		Data:           "setup",
		HashSoFar:      "s1",
		PreviousHash:   "",
		Sender:         "S",
		Receiver:       "R",
	}

	// Receives the setup chunk so replayID1's subscription lands at hash "hOther"
	wg.Go(func() {
		receivedChunk, err := subs[0].RecvChunk(
			ctx,
			SubscriptionTrigger{Sender: "S", Receiver: "R", MsgNumber: 0, ChunkNumber: 0, Slot: setupChunk.Slot},
			0,
		)
		if err != nil {
			t.Errorf("RecvChunk failed: %v", err)
			return
		}
		if !receivedChunk.Equal(setupChunk) {
			t.Errorf("received chunk mismatch: got %+v, want %+v", receivedChunk, setupChunk)
		}
	})

	if err := pub.SendChunk(ctx, setupChunk); err != nil {
		t.Fatalf("SendChunk failed: %v", err)
	}

	// Subscriptions the test chunk must not match: wrong hash, wrong slot, wrong predicate
	wg.Go(func() {
		_, err := subs[0].RecvChunk(ctx, SubscriptionTrigger{Sender: "S", Receiver: "R", MsgNumber: 0, ChunkNumber: 1, Slot: slot}, 0)
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Errorf("expected err=%v, got %v instead", context.DeadlineExceeded, err)
		}
	})
	wg.Go(func() {
		_, err := subs[1].RecvChunk(ctx, SubscriptionTrigger{Sender: "S", Receiver: "R", MsgNumber: 0, ChunkNumber: 1, Slot: slot + 1}, 0)
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Errorf("expected err=%v, got %v instead", context.DeadlineExceeded, err)
		}
	})
	wg.Go(func() {
		_, err := subs[2].RecvChunk(ctx, SubscriptionTrigger{StreamHash: "wrong", Slot: slot}, 0)
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Errorf("expected err=%v, got %v instead", context.DeadlineExceeded, err)
		}
	})

	expectedSubCount := 3
	for broker.TotalSubscriptions() < expectedSubCount {
		time.Sleep(1 * time.Millisecond)
	}

	testChunk := database.Chunk{
		SequenceNumber: 2,
		StreamID:       1,
		MsgNumber:      0,
		ChunkNumber:    1,
		Slot:           slot,
		Data:           "unwanted",
		HashSoFar:      "s2",
		PreviousHash:   "",
		Sender:         "S",
		Receiver:       "R",
	}

	if err := pub.SendChunk(ctx, testChunk); err == nil {
		t.Errorf("SendChunk succeeded despite no subscription matching the chunk")
	}

	if !broker.HasBufferedChunk() {
		t.Fatalf("broker was expected to hold a buffered chunk")
	}

	for range 500 {
		if broker.TotalSubscriptions() == 0 {
			break
		}

		time.Sleep(1 * time.Millisecond)
	}

	if subCount := broker.TotalSubscriptions(); subCount != 0 {
		t.Fatalf("expected 0 total subscriptions at the end, got %v instead", subCount)
	}
}

func TestChunkBrokerSubscriptionLifecycle(t *testing.T) {
	broker := NewChunkBroker(nil, nil)
	broker.SetSwitchingEnabled(false)

	pub, sub := broker.Publisher(), broker.NewSubscriber()
	defer sub.Close()

	chunk := database.Chunk{
		SequenceNumber: 1,
		StreamID:       1,
		MsgNumber:      0,
		ChunkNumber:    0,
		Slot:           0,
		Data:           "first",
		HashSoFar:      "s1",
		PreviousHash:   "",
		Sender:         "S",
		Receiver:       "R",
	}

	wg := sync.WaitGroup{}
	defer wg.Wait()

	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()

	wg.Go(func() {
		receivedChunk, err := sub.RecvChunk(
			ctx,
			SubscriptionTrigger{Sender: "S", Receiver: "R", MsgNumber: 0, ChunkNumber: 0, Slot: chunk.Slot},
			0,
		)
		if err != nil {
			t.Errorf("RecvChunk failed: %v", err)
			return
		}
		if !receivedChunk.Equal(chunk) {
			t.Errorf("received chunk mismatch: got %+v, want %+v", receivedChunk, chunk)
		}
	})

	for broker.TotalSubscriptions() < 1 {
		time.Sleep(1 * time.Millisecond)
	}

	if err := pub.SendChunk(ctx, chunk); err != nil {
		t.Fatalf("SendChunk failed: %v", err)
	}

	if subCount := broker.TotalSubscriptions(); subCount != 0 {
		t.Fatalf("expected 0 total subscriptions after delivery, got %v instead", subCount)
	}
}

func TestChunkBrokerCancellation(t *testing.T) {
	broker := NewChunkBroker(nil, nil)
	broker.SetSwitchingEnabled(false)

	pub := broker.Publisher()

	sub1 := broker.NewSubscriber()
	defer sub1.Close()

	sub2 := broker.NewSubscriber()
	defer sub2.Close()

	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()

	sub1Ctx, cancelSub1 := context.WithCancel(ctx)

	wg := sync.WaitGroup{}
	defer wg.Wait()

	chunk := database.Chunk{
		SequenceNumber: 1,
		StreamID:       1,
		MsgNumber:      0,
		ChunkNumber:    0,
		Slot:           0,
		Data:           "first",
		HashSoFar:      "s1",
		PreviousHash:   "",
		Sender:         "S",
		Receiver:       "R",
	}

	trigger := SubscriptionTrigger{Sender: "S", Receiver: "R", MsgNumber: 0, ChunkNumber: 0, Slot: chunk.Slot}

	wg.Go(func() {
		_, err := sub1.RecvChunk(sub1Ctx, trigger, 0)
		if !errors.Is(err, context.Canceled) {
			t.Errorf("RecvChunk: expected err=context.Canceled, got %v instead", err)
		}
	})

	wg.Go(func() {
		receivedChunk, err := sub2.RecvChunk(ctx, trigger, 0)
		if err != nil {
			t.Errorf("RecvChunk: %v", err)
			return
		}

		if receivedChunk == nil {
			t.Error("RecvChunk: got nil chunk")
		} else if *receivedChunk != chunk {
			t.Errorf("RecvChunk: unexpected chunk: got %v, want %v", *receivedChunk, chunk)
		}
	})

	for broker.TotalSubscriptions() < 2 {
		time.Sleep(1 * time.Millisecond)
	}

	cancelSub1()

	for broker.TotalSubscriptions() > 1 {
		if ctx.Err() != nil {
			t.Fatalf("timed out: %v", context.Cause(ctx))
		}

		time.Sleep(1 * time.Millisecond)
	}

	if subCount := broker.TotalSubscriptions(); subCount != 1 {
		t.Fatalf("expected 1 subscription after cancellation, got %v instead", subCount)
	}

	err := pub.SendChunk(ctx, chunk)
	if err != nil {
		cancel()
		t.Fatalf("SendChunk: %v", err)
	}

	wg.Wait()

	if subCount := broker.TotalSubscriptions(); subCount != 0 {
		t.Fatalf("expected 0 subscriptions, got %v instead", subCount)
	}
}

func TestChunkBrokerIdempotent(t *testing.T) {
	broker := NewChunkBroker(nil, nil)
	broker.SetSwitchingEnabled(false)

	pub := broker.Publisher()

	sub := broker.NewSubscriber()
	defer sub.Close()

	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()

	wg := sync.WaitGroup{}
	defer wg.Wait()

	chunks := []database.Chunk{
		{
			SequenceNumber: 1,
			StreamID:       1,
			MsgNumber:      0,
			ChunkNumber:    0,
			Slot:           0,
			Data:           "first",
			HashSoFar:      "s1",
			PreviousHash:   "",
			Sender:         "S",
			Receiver:       "R",
		},
		{
			SequenceNumber: 2,
			StreamID:       1,
			MsgNumber:      0,
			ChunkNumber:    1,
			Slot:           0,
			Data:           "second",
			HashSoFar:      "s2",
			PreviousHash:   "s1",
			Sender:         "S",
			Receiver:       "R",
		},
	}

	wg.Go(func() {
		for _, expectedChunk := range chunks {
			receivedChunk, err := sub.RecvChunk(
				ctx,
				SubscriptionTrigger{
					StreamHash: expectedChunk.HashSoFar,
					Slot:       expectedChunk.Slot,
				},
				0,
			)
			if err != nil {
				t.Errorf("RecvChunk: %v", err)
				return
			}

			if receivedChunk == nil {
				t.Errorf("RecvChunk: got nil chunk")
				return
			} else if *receivedChunk != expectedChunk {
				t.Errorf("RecvChunk: got %+v, expected %+v", receivedChunk, expectedChunk)
				return
			}
		}
	})

	for _, chunk := range []database.Chunk{chunks[0], chunks[0], chunks[1]} {
		err := pub.SendChunk(ctx, chunk)
		if err != nil {
			cancel()
			t.Fatalf("SendChunk: %v", err)
		}
	}

	wg.Wait()

	if subCount := broker.TotalSubscriptions(); subCount != 0 {
		t.Fatalf("expected 0 subscriptions, got %v instead", subCount)
	}
}

func makeChunkQueryFunc(chunks []database.Chunk) ChunkQueryFunc {
	return func(
		ctx context.Context,
		currentHashes map[types.Slot]string,
		minSequenceNumber types.SequenceNumber,
		trigger *SubscriptionTrigger,
	) (*database.Chunk, error) {
	outerLoop:
		for _, chunk := range chunks {
			if trigger != nil && !trigger.Check(&chunk) {
				continue
			}

			if chunk.SequenceNumber < minSequenceNumber {
				continue
			}

			foundHash := make(map[types.Slot]bool)
			for _, otherChunk := range chunks {
				if otherChunk.StreamID != chunk.StreamID {
					continue
				}

				hash := currentHashes[otherChunk.Slot]
				if otherChunk.HashSoFar == hash {
					foundHash[otherChunk.Slot] = true
				}
			}

			for slot := range currentHashes {
				if !foundHash[slot] && currentHashes[slot] != "" {
					continue outerLoop
				}
			}

			return new(chunk), nil
		}

		return nil, nil
	}
}

func makeConversationQueryFunc(chunks []database.Chunk) ConversationQueryFunc {
	return func(
		ctx context.Context,
		conversationID types.ConversationID,
		sentinelSequenceNumber types.SequenceNumber,
	) <-chan database.ChunkOrError {
		ch := make(chan database.ChunkOrError)

		go func() {
			defer close(ch)

			for _, chunk := range chunks {
				if types.ConversationID(chunk.StreamID) != conversationID {
					continue
				}

				if chunk.SequenceNumber >= sentinelSequenceNumber {
					break
				}

				select {
				case ch <- database.ChunkOrError{Chunk: new(chunk)}:
				case <-ctx.Done():
					return
				}
			}
		}()

		return ch
	}
}

type hashIndex struct {
	hash2Conversation map[string]map[types.ConversationID]database.Chunk
}

func newHashIndex() hashIndex {
	return hashIndex{
		hash2Conversation: make(map[string]map[types.ConversationID]database.Chunk),
	}
}

func (i *hashIndex) GetChunkByHash(hash string) (database.Chunk, bool) {
	chunks, ok := i.hash2Conversation[hash]
	if !ok {
		return database.Chunk{}, false
	}

	for _, chunk := range chunks {
		return chunk, true
	}

	return database.Chunk{}, false
}

func (i *hashIndex) DeleteChunk(hash string, sequenceNumber types.SequenceNumber) {
	chunks, ok := i.hash2Conversation[hash]
	if !ok {
		return
	}

	for id, chunk := range chunks {
		if chunk.SequenceNumber != sequenceNumber {
			continue
		}

		delete(chunks, id)
		return
	}
}

func (i *hashIndex) AddChunk(hash string, chunk database.Chunk) {
	chunks, ok := i.hash2Conversation[hash]
	if !ok {
		chunks = make(map[types.ConversationID]database.Chunk)
		i.hash2Conversation[hash] = chunks
	}

	chunks[types.ConversationID(chunk.StreamID)] = chunk
}

type hashStateMap struct {
	states map[types.ConversationReplayID]map[types.Slot]string
}

func newHashStateMap() hashStateMap {
	return hashStateMap{
		states: make(map[types.ConversationReplayID]map[types.Slot]string),
	}
}

func (m *hashStateMap) UpdateSlot(replayID types.ConversationReplayID, slot types.Slot, currentHash string) {
	replayState, ok := m.states[replayID]
	if !ok {
		replayState = make(map[types.Slot]string)
		m.states[replayID] = replayState
	}

	replayState[slot] = currentHash
}

func (m *hashStateMap) GetCurrentHash(replayID types.ConversationReplayID, slot types.Slot) string {
	replayState, ok := m.states[replayID]
	if !ok {
		return ""
	}

	return replayState[slot]
}

func (m *hashStateMap) GetActiveSlots(replayID types.ConversationReplayID) iter.Seq2[types.Slot, string] {
	return func(yield func(types.Slot, string) bool) {
		replayState, ok := m.states[replayID]
		if !ok {
			return
		}

		for slot, state := range replayState {
			if state == "" {
				continue
			}

			if !yield(slot, state) {
				break
			}
		}
	}
}

func TestChunkBrokerReplay(t *testing.T) {
	chunkList1 := []database.Chunk{
		{
			SequenceNumber: 1,
			StreamID:       1,
			MsgNumber:      0,
			ChunkNumber:    0,
			Slot:           0,
			Data:           "first",
			HashSoFar:      "s1",
			PreviousHash:   "",
			Sender:         "S",
			Receiver:       "R",
			EndOfMessage:   true,
		},
		{
			SequenceNumber:    2,
			StreamID:          1,
			MsgNumber:         0,
			ChunkNumber:       1,
			Slot:              0,
			Data:              "second",
			HashSoFar:         "s2",
			PreviousHash:      "s1",
			Sender:            "S",
			Receiver:          "R",
			EndOfMessage:      true,
			EndOfStream:       true,
			EndOfConversation: true,
		},
		{
			SequenceNumber:    3,
			StreamID:          2,
			MsgNumber:         0,
			ChunkNumber:       0,
			Slot:              0,
			Data:              "first",
			HashSoFar:         "s1",
			PreviousHash:      "",
			Sender:            "S",
			Receiver:          "R",
			EndOfMessage:      true,
			EndOfStream:       true,
			EndOfConversation: true,
		},
	}

	chunkList2 := []database.Chunk{
		{
			SequenceNumber: 1,
			StreamID:       1,
			MsgNumber:      0,
			ChunkNumber:    0,
			Slot:           0,
			Data:           "first",
			HashSoFar:      "s1",
			PreviousHash:   "",
			Sender:         "S",
			Receiver:       "R",
		},
		{
			SequenceNumber:    2,
			StreamID:          1,
			MsgNumber:         0,
			ChunkNumber:       1,
			Slot:              0,
			Data:              "second",
			HashSoFar:         "s2",
			PreviousHash:      "s1",
			Sender:            "S",
			Receiver:          "R",
			EndOfStream:       true,
			EndOfConversation: true,
		},
		{
			SequenceNumber: 3,
			StreamID:       2,
			MsgNumber:      0,
			ChunkNumber:    0,
			Slot:           0,
			Data:           "first",
			HashSoFar:      "s1",
			PreviousHash:   "",
			Sender:         "S",
			Receiver:       "R",
		},
		{
			SequenceNumber:    4,
			StreamID:          2,
			MsgNumber:         0,
			ChunkNumber:       1,
			Slot:              0,
			Data:              "third",
			HashSoFar:         "s3",
			PreviousHash:      "s1",
			Sender:            "S",
			Receiver:          "R",
			EndOfStream:       true,
			EndOfConversation: true,
		},
		{
			SequenceNumber: 5,
			StreamID:       3,
			MsgNumber:      0,
			ChunkNumber:    0,
			Slot:           0,
			Data:           "first",
			HashSoFar:      "s1",
			PreviousHash:   "",
			Sender:         "S",
			Receiver:       "R",
		},
		{
			SequenceNumber: 6,
			StreamID:       3,
			MsgNumber:      0,
			ChunkNumber:    1,
			Slot:           0,
			Data:           "fourth",
			HashSoFar:      "s4",
			PreviousHash:   "s1",
			Sender:         "S",
			Receiver:       "R",
		},
		{
			SequenceNumber:    7,
			StreamID:          3,
			MsgNumber:         0,
			ChunkNumber:       2,
			Slot:              0,
			Data:              "fifth",
			HashSoFar:         "s5",
			PreviousHash:      "s4",
			Sender:            "S",
			Receiver:          "R",
			EndOfStream:       true,
			EndOfConversation: true,
		},
	}

	tests := []struct {
		name        string
		senderRoles []types.Sender
		chunks      []database.Chunk
	}{
		{
			name:        "close_slot",
			senderRoles: []types.Sender{"S"},
			chunks:      chunkList1,
		},
		{
			name:        "close_slot_reverse",
			senderRoles: []types.Sender{"R"},
			chunks:      chunkList1,
		},
		{
			name:        "conversation_switching",
			senderRoles: []types.Sender{"S"},
			chunks:      chunkList2,
		},
		{
			name:        "conversation_switching_reverse",
			senderRoles: []types.Sender{"R"},
			chunks:      chunkList2,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			mutex := sync.Mutex{}

			hashIndex := newHashIndex()
			prevHashIndex := newHashIndex()

			hashStates := newHashStateMap()
			conversations := make(map[types.ConversationID]map[types.Slot][]database.Chunk)

			for _, chunk := range test.chunks {
				conv, ok := conversations[types.ConversationID(chunk.StreamID)]
				if !ok {
					conv = make(map[types.Slot][]database.Chunk)
					conversations[types.ConversationID(chunk.StreamID)] = conv
				}

				conv[chunk.Slot] = append(conv[chunk.Slot], chunk)

				hashIndex.AddChunk(chunk.HashSoFar, chunk)
				prevHashIndex.AddChunk(chunk.PreviousHash, chunk)
			}

			broker := NewChunkBroker(makeChunkQueryFunc(test.chunks), makeConversationQueryFunc(test.chunks))
			pub := broker.Publisher()

			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			defer cancel()

			wg := sync.WaitGroup{}
			defer wg.Wait()

			for _, conv := range conversations {
				sub := broker.NewSubscriber()

				for slot := range conv {
					wg.Go(func() {
						for {
							chunk, ok := func() (database.Chunk, bool) {
								mutex.Lock()
								defer mutex.Unlock()

								currentHash := hashStates.GetCurrentHash(sub.ReplayID(), slot)

							outer:
								for {
									candidate, ok := prevHashIndex.GetChunkByHash(currentHash)
									if !ok {
										t.Errorf("no continuation for hash %v", currentHash)
										return candidate, false
									}

									for _, slotState := range hashStates.GetActiveSlots(sub.ReplayID()) {
										if _, ok := hashIndex.GetChunkByHash(slotState); !ok {
											continue outer
										}
									}

									prevHashIndex.DeleteChunk(currentHash, candidate.SequenceNumber)
									return candidate, true
								}
							}()

							if !ok {
								return
							}

							trigger := SubscriptionTrigger{
								Slot:        chunk.Slot,
								Sender:      chunk.Sender,
								Receiver:    chunk.Receiver,
								MsgNumber:   chunk.MsgNumber,
								ChunkNumber: chunk.ChunkNumber,
							}

							if slices.Contains(test.senderRoles, chunk.Sender) {
								trigger.StreamHash = chunk.HashSoFar
							}


							receivedChunk, err := sub.RecvChunk(ctx, trigger, 0)
							if err != nil {
								t.Errorf("RecvChunk: %v", err)
								return
							}

							if !trigger.Check(receivedChunk) {
								t.Errorf(
									"got unexpected chunk: %+v, expected %+v",
									*receivedChunk,
									chunk,
								)
								return
							}

							ok = func() bool {
								mutex.Lock()
								defer mutex.Unlock()

								hashStates.UpdateSlot(sub.ReplayID(), receivedChunk.Slot, receivedChunk.HashSoFar)
								for _, slotState := range hashStates.GetActiveSlots(sub.ReplayID()) {
									if _, ok := hashIndex.GetChunkByHash(slotState); !ok {
										t.Errorf("invalid state %v for %v", slotState, chunk.StreamID)
										return false
									}
								}

								return true
							}()

							if !ok {
								return
							}

							var endOfStream bool
							var endOfConversation bool

							if slices.Contains(test.senderRoles, chunk.Sender) {
								endOfStream = chunk.EndOfStream
								endOfConversation = chunk.EndOfConversation
							} else {
								endOfStream = receivedChunk.EndOfStream
								endOfConversation = receivedChunk.EndOfConversation
							}

							if endOfStream {
								sub.CloseSlot(slot)

								if endOfConversation {
									sub.Close()
								}

								break
							}
						}
					})
				}
			}

			for _, chunk := range test.chunks {
				err := pub.SendChunk(ctx, chunk)
				if err != nil {
					cancel()
					t.Fatalf("SendChunk: %v", err)
				}
			}

			wg.Wait()

			if subCount := broker.TotalSubscriptions(); subCount != 0 {
				t.Fatalf("expected 0 subscriptions, got %v instead", subCount)
			}
		})
	}
}
