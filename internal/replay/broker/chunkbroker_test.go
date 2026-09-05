package broker

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/ivknv/netpb/internal/common"
	"github.com/ivknv/netpb/pkg/database"
	"github.com/ivknv/netpb/pkg/types"
)

func TestChunkBrokerSendAfterRecv(t *testing.T) {
	t.Parallel()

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
			subscription := sub.Subscribe(
				ctx,
				SubscriptionTrigger{StreamHash: want.HashSoFar, Slot: want.Slot},
				0,
			)
			receivedChunk, err := subscription.Recv()

			if err != nil {
				t.Errorf("RecvChunk failed: %v", err)
				return
			}
			if !receivedChunk.Equal(want) {
				t.Errorf("received chunk mismatch: got %+v, want %+v", receivedChunk, want)
				return
			}

			subscription.Accept()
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
	t.Parallel()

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

	subscription := sub.Subscribe(
		ctx,
		SubscriptionTrigger{StreamHash: chunk.HashSoFar, Slot: chunk.Slot},
		0,
	)
	receivedChunk, err := subscription.Recv()

	if err != nil {
		t.Fatalf("RecvChunk failed: %v", err)
	}
	if !receivedChunk.Equal(chunk) {
		t.Fatalf("received chunk mismatch: got %+v, want %+v", receivedChunk, chunk)
	}

	subscription.Accept()

	wg.Wait()

	if subCount := broker.TotalSubscriptions(); subCount != 0 {
		t.Fatalf("expected 0 total subscriptions at the end, got %v instead", subCount)
	}
}

func TestChunkBrokerPredicates(t *testing.T) {
	t.Parallel()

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

				subscription := spec.sub.Subscribe(ctx, trigger, 0)
				receivedChunk, err := subscription.Recv()
				if err != nil {
					t.Errorf("RecvChunk failed (%v, %v): %v", i, j, err)
					return
				}
				if !receivedChunk.Equal(want) {
					t.Errorf("received chunk mismatch: got %+v, want %+v", receivedChunk, want)
					return
				}

				subscription.Accept()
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
	t.Parallel()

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
			subscription := spec.sub.Subscribe(
				ctx,
				SubscriptionTrigger{Sender: "S", Receiver: "R", MsgNumber: 0, ChunkNumber: 0, Slot: spec.want.Slot},
				0,
			)
			receivedChunk, err := subscription.Recv()
			if err != nil {
				t.Errorf("RecvChunk failed: %v", err)
				return
			}
			if !receivedChunk.Equal(spec.want) {
				t.Errorf("received chunk mismatch: got %+v, want %+v", receivedChunk, spec.want)
				return
			}

			subscription.Accept()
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
	t.Parallel()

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
	t.Parallel()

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
		subscription := subs[0].Subscribe(
			ctx,
			SubscriptionTrigger{Sender: "S", Receiver: "R", MsgNumber: 0, ChunkNumber: 0, Slot: setupChunk.Slot},
			0,
		)

		receivedChunk, err := subscription.Recv()
		if err != nil {
			t.Errorf("RecvChunk failed: %v", err)
			return
		}
		if !receivedChunk.Equal(setupChunk) {
			t.Errorf("received chunk mismatch: got %+v, want %+v", receivedChunk, setupChunk)
			return
		}

		subscription.Accept()
	})

	if err := pub.SendChunk(ctx, setupChunk); err != nil {
		t.Fatalf("SendChunk failed: %v", err)
	}

	// Subscriptions the test chunk must not match: wrong hash, wrong slot, wrong predicate
	wg.Go(func() {
		_, err := subs[0].Subscribe(ctx, SubscriptionTrigger{Sender: "S", Receiver: "R", MsgNumber: 0, ChunkNumber: 1, Slot: slot}, 0).Recv()
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Errorf("expected err=%v, got %v instead", context.DeadlineExceeded, err)
		}
	})
	wg.Go(func() {
		_, err := subs[1].Subscribe(ctx, SubscriptionTrigger{Sender: "S", Receiver: "R", MsgNumber: 0, ChunkNumber: 1, Slot: slot + 1}, 0).Recv()
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Errorf("expected err=%v, got %v instead", context.DeadlineExceeded, err)
		}
	})
	wg.Go(func() {
		_, err := subs[2].Subscribe(ctx, SubscriptionTrigger{StreamHash: "wrong", Slot: slot}, 0).Recv()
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
	t.Parallel()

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
		subscription := sub.Subscribe(
			ctx,
			SubscriptionTrigger{Sender: "S", Receiver: "R", MsgNumber: 0, ChunkNumber: 0, Slot: chunk.Slot},
			0,
		)
		receivedChunk, err := subscription.Recv()
		if err != nil {
			t.Errorf("RecvChunk failed: %v", err)
			return
		}
		if !receivedChunk.Equal(chunk) {
			t.Errorf("received chunk mismatch: got %+v, want %+v", receivedChunk, chunk)
			return
		}

		subscription.Accept()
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
	t.Parallel()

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
		_, err := sub1.Subscribe(sub1Ctx, trigger, 0).Recv()
		if !errors.Is(err, context.Canceled) {
			t.Errorf("RecvChunk: expected err=context.Canceled, got %v instead", err)
		}
	})

	wg.Go(func() {
		subscription := sub2.Subscribe(ctx, trigger, 0)
		receivedChunk, err := subscription.Recv()
		if err != nil {
			t.Errorf("RecvChunk: %v", err)
			return
		}

		if *receivedChunk != chunk {
			t.Errorf("RecvChunk: unexpected chunk: got %v, want %v", *receivedChunk, chunk)
			return
		}

		subscription.Accept()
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
	t.Parallel()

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
			subscription := sub.Subscribe(
				ctx,
				SubscriptionTrigger{
					StreamHash: expectedChunk.HashSoFar,
					Slot:       expectedChunk.Slot,
				},
				0,
			)
			receivedChunk, err := subscription.Recv()
			if err != nil {
				t.Errorf("RecvChunk: %v", err)
				return
			}

			if *receivedChunk != expectedChunk {
				t.Errorf("RecvChunk: got %+v, expected %+v", receivedChunk, expectedChunk)
				return
			}

			subscription.Accept()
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

			for slot, hash := range currentHashes {
				if !foundHash[slot] && hash != "" {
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

func (i *hashIndex) GetChunkByHash(slot types.Slot, hash string, filter func(database.Chunk) bool) (database.Chunk, bool) {
	k := fmt.Sprintf("%d_%s", slot, hash)
	chunks, ok := i.hash2Conversation[k]
	if !ok {
		return database.Chunk{}, false
	}

	for _, chunk := range chunks {
		if filter(chunk) {
			return chunk, true
		}
	}

	return database.Chunk{}, false
}

func (i *hashIndex) DeleteChunk(slot types.Slot, hash string, sequenceNumber types.SequenceNumber) {
	k := fmt.Sprintf("%d_%s", slot, hash)
	chunks, ok := i.hash2Conversation[k]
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

func (i *hashIndex) AddChunk(slot types.Slot, hash string, chunk database.Chunk) {
	k := fmt.Sprintf("%d_%s", slot, hash)
	chunks, ok := i.hash2Conversation[k]
	if !ok {
		chunks = make(map[types.ConversationID]database.Chunk)
		i.hash2Conversation[k] = chunks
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

func (m *hashStateMap) GetActiveSlots(replayID types.ConversationReplayID) map[types.Slot]string {
	result := make(map[types.Slot]string)

	replayState, ok := m.states[replayID]
	if !ok {
		return result
	}

	for slot, state := range replayState {
		if state == "" {
			continue
		}

		result[slot] = state
	}

	return result
}

var (
	testPlaybook1 = common.NewChunkListBuilder().
		ConversationID(1).
			Slot(0).
				From("client").To("server").
					Chunk("some exa", false).
					Chunk("mple dat", false).
					Chunk("a over h", false).
					Chunk("ere\nsome", false).
					Chunk(" more da", false).
					Chunk("ta", true).
				From("server").To("client").
					Chunk("atad ero", false).
					Chunk("m emos\ne", false).
					Chunk("reh revo", false).
					Chunk(" atad el", false).
					Chunk("pmaxe em", false).
					Chunk("so", true).
			EndOfStream().
		EndOfConversation().

		ConversationID(2).
			Slot(0).
				From("client").To("server").
					Chunk("some exa", false).
					Chunk("mple dat", false).
					Chunk("a, excep", false).
					Chunk("t it's d", false).
					Chunk("ifferent", false).
					Chunk(" this ti", false).
					Chunk("me", true).
				From("server").To("client").
					Chunk("emit sih", false).
					Chunk("t tneref", false).
					Chunk("fid s'ti", false).
					Chunk(" tpecxe ", false).
					Chunk(",atad el", false).
					Chunk("pmaxe em", false).
					Chunk("os", true).
			EndOfStream().
		EndOfConversation().

		ConversationID(3).
			Slot(0).
				From("client").To("server").
					Chunk("reverse ", false).
					Chunk("this str", false).
					Chunk("ing", true).
				From("server").To("client").
					Chunk("gnirts s", false).
					Chunk("iht esre", false).
					Chunk("ver", true).
			EndOfStream().
		EndOfConversation().
		List()

	testPlaybook2 = common.NewChunkListBuilder().
		ConversationID(1).
			Slot(0).
				From("client").To("server").Chunk("->123456", true).
				From("server").To("client").Chunk("<-654321", true).
				From("client").To("server").Chunk("->111111", true).
				From("server").To("client").Chunk("<-000000", true).
			EndOfStream().
		EndOfConversation().

		ConversationID(2).
			Slot(0).
				From("client").To("server").Chunk("->123456", true).
				From("server").To("client").Chunk("<-654321", true).
				From("client").To("server").Chunk("->111111", true).
				From("server").To("client").Chunk("<-000000", true).
			EndOfStream().
		EndOfConversation().
		List()

	testPlaybook3 = common.NewChunkListBuilder().
		ConversationID(1).Slot(0).From("client").To("server").
			Chunk("->1", true).
		ConversationID(2).Slot(0).From("client").To("server").
			Chunk("->1", true).
		ConversationID(1).Slot(0).From("server").To("client").
			Chunk("<-2", true).
		ConversationID(2).Slot(0).From("server").To("client").
			Chunk("<-2", true).
		ConversationID(1).Slot(0).From("client").To("server").
			Chunk("->3", true).
		ConversationID(2).Slot(0).From("client").To("server").
			Chunk("->3", true).
		ConversationID(1).Slot(0).From("server").To("client").
			Chunk("<-4", true).
		ConversationID(2).Slot(0).From("server").To("client").
			Chunk("<-4", true).
		ConversationID(1).Slot(0).From("client").To("server").
			Chunk("->5", true).
		ConversationID(2).Slot(0).From("client").To("server").
			Chunk("->50", true).
		ConversationID(1).Slot(0).From("client").To("server").
			Chunk("->6", true).
		ConversationID(2).Slot(0).From("client").To("server").
			Chunk("->60", true).
		ConversationID(1).Slot(0).From("server").To("client").
			Chunk("<-7", true).EndOfStream().EndOfConversation().
		ConversationID(2).Slot(0).From("server").To("client").
			Chunk("<-70", true).EndOfStream().EndOfConversation().
		List()

	testPlaybook4 = common.NewChunkListBuilder().
		ConversationID(1).Slot(0).From("client").To("server").
			Chunk("->1", true).
		ConversationID(2).Slot(0).From("client").To("server").
			Chunk("->1", true).
		ConversationID(1).Slot(0).From("server").To("client").
			Chunk("<-2", true).
		ConversationID(2).Slot(0).From("server").To("client").
			Chunk("<-2", true).

		ConversationID(1).Slot(0).From("client").To("server").
			Chunk("<-3", true).
		ConversationID(2).Slot(0).From("server").To("client").
			Chunk("->3", true).

		ConversationID(1).Slot(0).From("server").To("client").
			Chunk("<-4", true).
		ConversationID(2).Slot(0).From("server").To("client").
			Chunk("<-4", true).
		ConversationID(1).Slot(0).From("client").To("server").
			Chunk("->5", true).
		ConversationID(2).Slot(0).From("client").To("server").
			Chunk("->50", true).
		ConversationID(1).Slot(0).From("client").To("server").
			Chunk("->6", true).
		ConversationID(2).Slot(0).From("client").To("server").
			Chunk("->60", true).
		ConversationID(1).Slot(0).From("server").To("client").
			Chunk("<-7", true).EndOfStream().EndOfConversation().
		ConversationID(2).Slot(0).From("server").To("client").
			Chunk("<-70", true).EndOfStream().EndOfConversation().
		List()

	closeSlotTestPlaybook = common.NewChunkListBuilder().
		ConversationID(1).
			Slot(0).From("S").To("R").
				Chunk("first", true).
				Chunk("second", true).
			EndOfStream().
		EndOfConversation().
		ConversationID(2).
			Slot(0).From("S").To("R").
				Chunk("first", true).
			EndOfStream().
		EndOfConversation().
		List()

	basicConversationSwitchTestPlaybook = common.NewChunkListBuilder().
		ConversationID(1).
			Slot(0).From("S").To("R").
				Chunk("first", false).
				Chunk("second", true).
			EndOfStream().
		EndOfConversation().

		ConversationID(2).
			Slot(0).From("S").To("R").
				Chunk("first", false).
				Chunk("third", true).
			EndOfStream().
		EndOfConversation().

		ConversationID(3).
			Slot(0).From("S").To("R").
				Chunk("first", false).
				Chunk("fourth", false).
				Chunk("fifth", true).
			EndOfStream().
		EndOfConversation().
		List()

	multiSlotTestPlaybook = common.NewChunkListBuilder().
		ConversationID(1).
			Slot(0).From("client").To("server").
				Chunk("request A1", false).
				Chunk("request A2", false).
				Chunk("request A3", true).
			EndOfStream().
			Slot(1).From("server").To("client").
				Chunk("response A1", false).
				Chunk("response A2", false).
				Chunk("response A3", true).
			EndOfStream().
		EndOfConversation().
		ConversationID(2).
			Slot(0).From("client").To("server").
				Chunk("request A1", false).
				Chunk("request A2", true).
				Chunk("request B1", false).
				Chunk("request B2", false).
				Chunk("request B3", true).
			EndOfStream().
			Slot(1).From("server").To("client").
				Chunk("response A1", false).
				Chunk("response A2", true).
				Chunk("response B1", false).
				Chunk("response B2", false).
				Chunk("response B3", true).
			EndOfStream().
		EndOfConversation().
		ConversationID(3).
			Slot(0).From("client").To("server").
				Chunk("request A1", false).
				Chunk("request A2", true).
				Chunk("request B1", false).
				Chunk("request B2", false).
				Chunk("request B3", true).
			EndOfStream().
			Slot(1).From("server").To("client").
				Chunk("response A1", false).
				Chunk("response A2", true).
				Chunk("response B1", false).
				Chunk("response B2", false).
				Chunk("response B3", true).
			EndOfStream().
		EndOfConversation().
		List()
)

func TestChunkBrokerReplay(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name        string
		senderRoles []types.Sender
		chunks      []database.Chunk
	}{
		{
			name:        "close_slot",
			senderRoles: []types.Sender{"S"},
			chunks:      closeSlotTestPlaybook,
		},
		{
			name:        "close_slot_reverse",
			senderRoles: []types.Sender{"R"},
			chunks:      closeSlotTestPlaybook,
		},
		{
			name:        "conversation_switching",
			senderRoles: []types.Sender{"S"},
			chunks:      basicConversationSwitchTestPlaybook,
		},
		{
			name:        "conversation_switching_reverse",
			senderRoles: []types.Sender{"R"},
			chunks:      basicConversationSwitchTestPlaybook,
		},
		{
			name:        "playbook1",
			senderRoles: []types.Sender{"client"},
			chunks:      testPlaybook1,
		},
		{
			name:        "playbook1_reverse",
			senderRoles: []types.Sender{"server"},
			chunks:      testPlaybook1,
		},
		{
			name:        "playbook2",
			senderRoles: []types.Sender{"client"},
			chunks:      testPlaybook2,
		},
		{
			name:        "playbook2_reverse",
			senderRoles: []types.Sender{"server"},
			chunks:      testPlaybook2,
		},
		{
			name:        "playbook3",
			senderRoles: []types.Sender{"client"},
			chunks:      testPlaybook3,
		},
		{
			name:        "playbook3_reverse",
			senderRoles: []types.Sender{"server"},
			chunks:      testPlaybook3,
		},
		{
			name:        "playbook4",
			senderRoles: []types.Sender{"client"},
			chunks:      testPlaybook4,
		},
		{
			name:        "playbook4_reverse",
			senderRoles: []types.Sender{"server"},
			chunks:      testPlaybook4,
		},
		{
			name:        "multi_slot_playbook",
			senderRoles: []types.Sender{"client"},
			chunks:      multiSlotTestPlaybook,
		},
		{
			name:        "multi_slot_playbook",
			senderRoles: []types.Sender{"server", "other"},
			chunks:      multiSlotTestPlaybook,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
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

				hashIndex.AddChunk(chunk.Slot, chunk.HashSoFar, chunk)
				prevHashIndex.AddChunk(chunk.Slot, chunk.PreviousHash, chunk)
			}

			chunkQueryFunc := makeChunkQueryFunc(test.chunks)
			broker := NewChunkBroker(chunkQueryFunc, makeConversationQueryFunc(test.chunks))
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
							chunk, ok := func() (*database.Chunk, bool) {
								mutex.Lock()
								defer mutex.Unlock()

								currentHash := hashStates.GetCurrentHash(sub.ReplayID(), slot)
								states := hashStates.GetActiveSlots(sub.ReplayID())

								visited := make(map[types.SequenceNumber]struct{})
								filter := func(chunk database.Chunk) bool {
									_, ok := visited[chunk.SequenceNumber]
									return !ok
								}

								for {
									candidate, ok := prevHashIndex.GetChunkByHash(slot, currentHash, filter)
									if !ok {
										t.Errorf("replayID %v, slot %v: no continuation for hash \"%v\"", sub.ReplayID(), slot, currentHash)
										return &candidate, false
									}

									trigger := SubscriptionTrigger{
										StreamHash: candidate.HashSoFar,
										Slot: slot,
									}

									queryResult, err := chunkQueryFunc(ctx, states, 0, &trigger)
									if err != nil {
										t.Errorf("chunkQueryFunc: %v", err)
										return nil, false
									}

									if queryResult == nil {
										visited[candidate.SequenceNumber] = struct{}{}
										continue
									}

									prevHashIndex.DeleteChunk(slot, currentHash, candidate.SequenceNumber)
									return &candidate, true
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

							subscription := sub.Subscribe(ctx, trigger, 0)
							receivedChunk, err := subscription.Recv()
							if err != nil {
								t.Errorf("RecvChunk replayID=%v, chunk=%+v: %v", sub.ReplayID(), chunk, err)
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

								filter := func(c database.Chunk) bool {
									return c.StreamID == receivedChunk.StreamID
								}

								hashStates.UpdateSlot(sub.ReplayID(), receivedChunk.Slot, receivedChunk.HashSoFar)
								for slot, slotState := range hashStates.GetActiveSlots(sub.ReplayID()) {
									if _, ok := hashIndex.GetChunkByHash(slot, slotState, filter); !ok {
										t.Errorf("invalid state %v for %v", slotState, chunk.StreamID)
										return false
									}
								}

								return true
							}()

							if !ok {
								return
							}

							subscription.Accept()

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
					t.Fatalf("SendChunk at SequenceNumber=%v: %v", chunk.SequenceNumber, err)
				}
			}

			wg.Wait()

			if subCount := broker.TotalSubscriptions(); subCount != 0 {
				t.Fatalf("expected 0 subscriptions, got %v instead", subCount)
			}
		})
	}
}
