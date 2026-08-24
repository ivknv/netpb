package broker

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/ivknv/netpb/pkg/database"
	"github.com/ivknv/netpb/pkg/types"
)

func TestChunkBrokerSendAfterRecv(t *testing.T) {
	broker := NewChunkBroker(nil)
	pub, sub := broker.Publisher(), broker.NewSubscriber()
	defer sub.Close()

	slot := types.Slot(0)

	chunk1 := database.Chunk{
		Slot:             slot,
		Data:             "first",
		HashSoFar:        "s1",
		PreviousHash:     "",
		ConversationHash: "h1",
		Sender:           "S",
		Receiver:         "R",
	}
	chunk2 := database.Chunk{
		Slot:             slot,
		Data:             "second",
		HashSoFar:        "s2",
		PreviousHash:     "h1",
		ConversationHash: "h2",
		Sender:           "S",
		Receiver:         "R",
	}

	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()

	wg := sync.WaitGroup{}
	defer wg.Wait()

	wg.Go(func() {
		for _, want := range []database.Chunk{chunk1, chunk2} {
			receivedChunk, err := sub.RecvChunk(
				ctx,
				want.Slot,
				SubscriptionTrigger{StreamHash: want.HashSoFar},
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
	broker := NewChunkBroker(nil)
	pub, sub := broker.Publisher(), broker.NewSubscriber()
	defer sub.Close()

	chunk := database.Chunk{
		Slot:             3,
		Data:             "first",
		HashSoFar:        "s1",
		PreviousHash:     "",
		ConversationHash: "h1",
		Sender:           "S",
		Receiver:         "R",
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
		chunk.Slot,
		SubscriptionTrigger{StreamHash: chunk.HashSoFar},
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
		Slot:             slot,
		Data:             "A",
		HashSoFar:        "sA",
		PreviousHash:     "",
		ConversationHash: "hA",
		Sender:           "SA",
		Receiver:         "RA",
		MsgNumber:        0,
		ChunkNumber:      0,
	}
	chunkB := database.Chunk{
		Slot:             slot,
		Data:             "B",
		HashSoFar:        "sB",
		PreviousHash:     "",
		ConversationHash: "hB",
		Sender:           "SB",
		Receiver:         "RB",
		MsgNumber:        0,
		ChunkNumber:      0,
	}

	chunkC := database.Chunk{
		Slot:             slot,
		Data:             "C",
		HashSoFar:        "sC",
		PreviousHash:     "hA",
		ConversationHash: "hC",
		Sender:           "SC",
		Receiver:         "RC",
		MsgNumber:        0,
		ChunkNumber:      1,
	}

	chunkD := database.Chunk{
		Slot:             slot,
		Data:             "D",
		HashSoFar:        "sD",
		PreviousHash:     "hB",
		ConversationHash: "hD",
		Sender:           "SD",
		Receiver:         "RD",
		MsgNumber:        0,
		ChunkNumber:      1,
	}

	broker := NewChunkBroker(nil)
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
				{StreamHash: "sB"},
				{Sender: "SD", Receiver: "RD", MsgNumber: 0, ChunkNumber: 1},
			},
		},
		{
			sub2,
			[]database.Chunk{chunkA, chunkC},
			[]SubscriptionTrigger{
				{StreamHash: "sA"},
				{Sender: "SC", Receiver: "RC", MsgNumber: 0, ChunkNumber: 1},
			},
		},
	}

	for i, spec := range specs {
		wg.Go(func() {
			for i := range spec.chunks {
				want := spec.chunks[i]
				predicate := spec.triggers[i]

				receivedChunk, err := spec.sub.RecvChunk(ctx, slot, predicate)
				if err != nil {
					t.Errorf("RecvChunk failed: %v", err)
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

	for _, chunk := range []database.Chunk{chunkA, chunkC, chunkB, chunkD} {
		if err := pub.SendChunk(ctx, chunk); err != nil {
			t.Fatalf("SendChunk failed: %v", err)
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
		Slot:             slotA,
		Data:             "A",
		HashSoFar:        "sA",
		PreviousHash:     "",
		ConversationHash: "hA",
		Sender:           "S",
		Receiver:         "R",
	}
	chunkB := database.Chunk{
		Slot:             slotB,
		Data:             "B",
		HashSoFar:        "sB",
		PreviousHash:     "",
		ConversationHash: "hB",
		Sender:           "S",
		Receiver:         "R",
	}

	broker := NewChunkBroker(nil)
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
				spec.want.Slot,
				SubscriptionTrigger{Sender: "S", Receiver: "R", MsgNumber: 0, ChunkNumber: 0},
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
	broker := NewChunkBroker(nil)
	pub := broker.Publisher()

	chunk := database.Chunk{
		Slot:             0,
		Data:             "first",
		HashSoFar:        "s1",
		PreviousHash:     "",
		ConversationHash: "h1",
		Sender:           "S",
		Receiver:         "R",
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
	broker := NewChunkBroker(nil)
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
		Slot:             slot,
		Data:             "setup",
		HashSoFar:        "s1",
		PreviousHash:     "",
		ConversationHash: "hOther",
		Sender:           "S",
		Receiver:         "R",
	}

	// Receives the setup chunk so replayID1's subscription lands at hash "hOther"
	wg.Go(func() {
		receivedChunk, err := subs[0].RecvChunk(
			ctx,
			setupChunk.Slot,
			SubscriptionTrigger{Sender: "S", Receiver: "R", MsgNumber: 0, ChunkNumber: 0},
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
		_, err := subs[0].RecvChunk(ctx, slot, SubscriptionTrigger{Sender: "S", Receiver: "R", MsgNumber: 0, ChunkNumber: 1})
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Errorf("expected err=%v, got %v instead", context.DeadlineExceeded, err)
		}
	})
	wg.Go(func() {
		_, err := subs[1].RecvChunk(ctx, slot+1, SubscriptionTrigger{Sender: "S", Receiver: "R", MsgNumber: 0, ChunkNumber: 1})
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Errorf("expected err=%v, got %v instead", context.DeadlineExceeded, err)
		}
	})
	wg.Go(func() {
		_, err := subs[2].RecvChunk(ctx, slot, SubscriptionTrigger{StreamHash: "wrong"})
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Errorf("expected err=%v, got %v instead", context.DeadlineExceeded, err)
		}
	})

	expectedSubCount := 3
	for broker.TotalSubscriptions() < expectedSubCount {
		time.Sleep(1 * time.Millisecond)
	}

	testChunk := database.Chunk{
		Slot:             slot,
		Data:             "unwanted",
		HashSoFar:        "s2",
		PreviousHash:     "",
		ConversationHash: "hTest",
		Sender:           "S",
		Receiver:         "R",
		MsgNumber:        0,
		ChunkNumber:      1,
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

func TestChunkBrokerMultiSlotRelocation(t *testing.T) {
	broker := NewChunkBroker(nil)
	pub, sub := broker.Publisher(), broker.NewSubscriber()
	defer sub.Close()

	chunk1 := database.Chunk{
		Slot:             0,
		Data:             "first",
		HashSoFar:        "s1",
		PreviousHash:     "",
		ConversationHash: "h1",
		Sender:           "S",
		Receiver:         "R",
	}
	chunk2 := database.Chunk{
		Slot:             1,
		Data:             "second",
		HashSoFar:        "s2",
		PreviousHash:     "h1",
		ConversationHash: "h2",
		Sender:           "S",
		Receiver:         "R",
	}

	wg := sync.WaitGroup{}
	defer wg.Wait()

	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()

	specs := []struct {
		slot types.Slot
		want database.Chunk
	}{
		{chunk1.Slot, chunk1},
		{chunk2.Slot, chunk2},
	}

	for _, spec := range specs {
		wg.Go(func() {
			receivedChunk, err := sub.RecvChunk(
				ctx,
				spec.slot,
				SubscriptionTrigger{Sender: "S", Receiver: "R", MsgNumber: 0, ChunkNumber: 0},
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

	for broker.TotalSubscriptions() < 1 {
		time.Sleep(1 * time.Millisecond)
	}

	if err := pub.SendChunk(ctx, chunk1); err != nil {
		t.Fatalf("SendChunk failed: %v", err)
	}
	if err := pub.SendChunk(ctx, chunk2); err != nil {
		t.Fatalf("SendChunk failed: %v", err)
	}

	if subCount := broker.TotalSubscriptions(); subCount != 0 {
		t.Fatalf("expected 0 total subscriptions at the end, got %v instead", subCount)
	}
}

func TestChunkBrokerSubscriptionLifecycle(t *testing.T) {
	broker := NewChunkBroker(nil)
	pub, sub := broker.Publisher(), broker.NewSubscriber()
	defer sub.Close()

	chunk := database.Chunk{
		Slot:             0,
		Data:             "first",
		HashSoFar:        "s1",
		PreviousHash:     "",
		ConversationHash: "h1",
		Sender:           "S",
		Receiver:         "R",
	}

	wg := sync.WaitGroup{}
	defer wg.Wait()

	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()

	wg.Go(func() {
		receivedChunk, err := sub.RecvChunk(
			ctx,
			chunk.Slot,
			SubscriptionTrigger{Sender: "S", Receiver: "R", MsgNumber: 0, ChunkNumber: 0},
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
	broker := NewChunkBroker(nil)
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
		Slot:             0,
		Data:             "first",
		HashSoFar:        "s1",
		PreviousHash:     "",
		ConversationHash: "h1",
		Sender:           "S",
		Receiver:         "R",
	}

	trigger := SubscriptionTrigger{Sender: "S", Receiver: "R", MsgNumber: 0, ChunkNumber: 0}

	wg.Go(func() {
		_, err := sub1.RecvChunk(sub1Ctx, chunk.Slot, trigger)
		if !errors.Is(err, context.Canceled) {
			t.Errorf("RecvChunk: expected err=context.Canceled, got %v instead", err)
		}
	})

	wg.Go(func() {
		receivedChunk, err := sub2.RecvChunk(ctx, chunk.Slot, trigger)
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
		t.Fatalf("SendChunk: %v", err)
	}

	wg.Wait()

	if subCount := broker.TotalSubscriptions(); subCount != 0 {
		t.Fatalf("expected 0 subscriptions, got %v instead", subCount)
	}
}

func TestChunkBrokerChunkCallback(t *testing.T) {
	callbackCallCount := 0
	callback := func(chunk *database.Chunk, replayID types.ConversationReplayID) {
		callbackCallCount++
	}

	broker := NewChunkBroker(callback)
	pub, sub := broker.Publisher(), broker.NewSubscriber()
	defer sub.Close()

	slot := types.Slot(0)
	chunk := database.Chunk{
		Slot:             slot,
		Data:             "first",
		HashSoFar:        "s1",
		PreviousHash:     "",
		ConversationHash: "h1",
		Sender:           "S",
		Receiver:         "R",
	}

	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()

	wg := sync.WaitGroup{}
	defer wg.Wait()

	wg.Go(func() {
		_, err := sub.RecvChunk(ctx, slot, SubscriptionTrigger{StreamHash: "s1"})
		if err != nil {
			t.Errorf("RecvChunk: %v", err)
		}
	})

	err := pub.SendChunk(ctx, chunk)
	if err != nil {
		t.Fatalf("SendChunk: %v", err)
	}

	if callbackCallCount != 1 {
		t.Fatalf("callbackCallCount: expected %v, got %v instead", 1, callbackCallCount)
	}
}
