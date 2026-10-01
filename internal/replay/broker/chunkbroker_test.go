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
	t.Parallel()

	broker := NewChunkBroker(nil, nil, nil)
	broker.SetSwitchingEnabled(false)

	pub, sub := broker.Publisher(), broker.NewSubscriber()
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
			receivedChunk, err := subscription.Recv(ctx)

			if err != nil {
				t.Errorf("RecvChunk failed: %v", err)
				return
			}
			if !receivedChunk.Equal(want) {
				t.Errorf("received chunk mismatch: got %+v, want %+v", receivedChunk, want)
				return
			}

			if err := subscription.Accept(ctx); err != nil {
				t.Errorf("subscription.Accept(): %v", err)
				return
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
	t.Parallel()

	broker := NewChunkBroker(nil, nil, nil)
	broker.SetSwitchingEnabled(false)

	pub, sub := broker.Publisher(), broker.NewSubscriber()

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
	receivedChunk, err := subscription.Recv(ctx)

	if err != nil {
		t.Fatalf("RecvChunk failed: %v", err)
	}
	if !receivedChunk.Equal(chunk) {
		t.Fatalf("received chunk mismatch: got %+v, want %+v", receivedChunk, chunk)
	}

	if err := subscription.Accept(ctx); err != nil {
		t.Fatalf("subscription.Accept(): %v", err)
	}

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

	broker := NewChunkBroker(nil, nil, nil)
	broker.SetSwitchingEnabled(false)

	pub := broker.Publisher()
	sub1 := broker.NewSubscriber()
	sub2 := broker.NewSubscriber()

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
				receivedChunk, err := subscription.Recv(ctx)
				if err != nil {
					t.Errorf("RecvChunk failed (%v, %v): %v", i, j, err)
					return
				}
				if !receivedChunk.Equal(want) {
					t.Errorf("received chunk mismatch: got %+v, want %+v", receivedChunk, want)
					return
				}

				if err := subscription.Accept(ctx); err != nil {
					t.Errorf("subscription.Accept(): %v", err)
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

	broker := NewChunkBroker(nil, nil, nil)
	broker.SetSwitchingEnabled(false)

	pub := broker.Publisher()
	sub1 := broker.NewSubscriber()
	sub2 := broker.NewSubscriber()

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
			receivedChunk, err := subscription.Recv(ctx)
			if err != nil {
				t.Errorf("RecvChunk failed: %v", err)
				return
			}
			if !receivedChunk.Equal(spec.want) {
				t.Errorf("received chunk mismatch: got %+v, want %+v", receivedChunk, spec.want)
				return
			}

			if err := subscription.Accept(ctx); err != nil {
				t.Errorf("subscription.Accept(): %v", err)
				return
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
	t.Parallel()

	broker := NewChunkBroker(nil, nil, nil)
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

	broker := NewChunkBroker(nil, nil, nil)
	broker.SetSwitchingEnabled(false)
	pub := broker.Publisher()

	subs := []Subscriber{}

	for range 3 {
		sub := broker.NewSubscriber()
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

		receivedChunk, err := subscription.Recv(ctx)
		if err != nil {
			t.Errorf("RecvChunk failed: %v", err)
			return
		}
		if !receivedChunk.Equal(setupChunk) {
			t.Errorf("received chunk mismatch: got %+v, want %+v", receivedChunk, setupChunk)
			return
		}

		if err := subscription.Accept(ctx); err != nil {
			t.Errorf("subscription.Accept(): %v", err)
			return
		}
	})

	if err := pub.SendChunk(ctx, setupChunk); err != nil {
		t.Fatalf("SendChunk failed: %v", err)
	}

	// Subscriptions the test chunk must not match: wrong slot, wrong predicate
	wg.Go(func() {
		_, err := subs[1].Subscribe(ctx, SubscriptionTrigger{Sender: "S", Receiver: "R", MsgNumber: 0, ChunkNumber: 1, Slot: slot + 1}, 0).Recv(ctx)
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Errorf("expected err=%v, got %v instead", context.DeadlineExceeded, err)
		}
	})
	wg.Go(func() {
		_, err := subs[2].Subscribe(ctx, SubscriptionTrigger{StreamHash: "wrong", Slot: slot}, 0).Recv(ctx)
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Errorf("expected err=%v, got %v instead", context.DeadlineExceeded, err)
		}
	})

	expectedSubCount := 2
	for broker.TotalSubscriptions() < expectedSubCount {
		if ctx.Err() != nil {
			t.Fatalf("context error: %v", context.Cause(ctx))
		}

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

	if err := pub.SendChunk(ctx, testChunk); !errors.Is(err, ErrInvalidState) {
		t.Fatalf("SendChunk: expected err=%v, got %v instead", ErrInvalidState, err)
	}

	wg.Wait()

	if !broker.HasBufferedChunk() {
		t.Fatalf("broker was expected to hold a buffered chunk")
	}

	if subCount := broker.TotalSubscriptions(); subCount != 0 {
		t.Fatalf("expected 0 total subscriptions at the end, got %v instead", subCount)
	}
}

func TestChunkBrokerSubscriptionLifecycle(t *testing.T) {
	t.Parallel()

	broker := NewChunkBroker(nil, nil, nil)
	broker.SetSwitchingEnabled(false)

	pub, sub := broker.Publisher(), broker.NewSubscriber()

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
		receivedChunk, err := subscription.Recv(ctx)
		if err != nil {
			t.Errorf("RecvChunk failed: %v", err)
			return
		}
		if !receivedChunk.Equal(chunk) {
			t.Errorf("received chunk mismatch: got %+v, want %+v", receivedChunk, chunk)
			return
		}

		if err := subscription.Accept(ctx); err != nil {
			t.Errorf("subscription.Accept(): %v", err)
			return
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
	t.Parallel()

	broker := NewChunkBroker(nil, nil, nil)
	broker.SetSwitchingEnabled(false)

	pub := broker.Publisher()

	sub1 := broker.NewSubscriber()
	sub2 := broker.NewSubscriber()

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
		_, err := sub1.Subscribe(sub1Ctx, trigger, 0).Recv(sub1Ctx)
		if !errors.Is(err, context.Canceled) {
			t.Errorf("RecvChunk: expected err=context.Canceled, got %v instead", err)
		}
	})

	wg.Go(func() {
		subscription := sub2.Subscribe(ctx, trigger, 0)
		receivedChunk, err := subscription.Recv(ctx)
		if err != nil {
			t.Errorf("RecvChunk: %v", err)
			return
		}

		if *receivedChunk != chunk {
			t.Errorf("RecvChunk: unexpected chunk: got %v, want %v", *receivedChunk, chunk)
			return
		}

		if err := subscription.Accept(ctx); err != nil {
			t.Errorf("subscription.Accept(): %v", err)
			return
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
	t.Parallel()

	broker := NewChunkBroker(nil, nil, nil)
	broker.SetSwitchingEnabled(false)

	pub := broker.Publisher()

	sub := broker.NewSubscriber()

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
			receivedChunk, err := subscription.Recv(ctx)
			if err != nil {
				t.Errorf("RecvChunk: %v", err)
				return
			}

			if *receivedChunk != expectedChunk {
				t.Errorf("RecvChunk: got %+v, expected %+v", receivedChunk, expectedChunk)
				return
			}

			if err := subscription.Accept(ctx); err != nil {
				t.Errorf("subscription.Accept(): %v", err)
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
