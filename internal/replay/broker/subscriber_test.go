package broker

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ivknv/netpb/pkg/database"
	"github.com/ivknv/netpb/pkg/types"
)

var errHedgeTest error = errors.New("test error from hedgeQuery")

func neverExists(
	context.Context,
	map[types.Slot]string,
	types.SequenceNumber,
	SubscriptionTrigger,
) (*database.Chunk, error) {
	return nil, nil
}

func alwaysExists(
	context.Context,
	map[types.Slot]string,
	types.SequenceNumber,
	SubscriptionTrigger,
) (*database.Chunk, error) {
	return &database.Chunk{SequenceNumber: 123}, nil
}

func alwaysFails(
	context.Context,
	map[types.Slot]string,
	types.SequenceNumber,
	SubscriptionTrigger,
) (*database.Chunk, error) {
	return nil, errHedgeTest
}

func TestSubscriberHedgeDelayWorks(t *testing.T) {
	t.Parallel()

	broker := NewChunkBroker(alwaysFails, nil, nil)
	broker.SetSwitchingEnabled(false)

	pub, sub := broker.Publisher(), broker.NewSubscriber()

	chunk := database.Chunk{
		SequenceNumber: 1,
		Slot:           0,
		StreamID:       1,
		Data:           "first",
		HashSoFar:      "s1",
		PreviousHash:   "",
		Sender:         "S",
		Receiver:       "R",
	}

	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()

	wg := sync.WaitGroup{}
	defer wg.Wait()

	wg.Go(func() {
		subscription := sub.Subscribe(
			ctx,
			SubscriptionTrigger{StreamHash: "s1", Slot: chunk.Slot},
			time.Second,
		)
		receivedChunk, err := subscription.Recv(ctx)
		if err != nil {
			t.Errorf("RecvChunk: %v", err)
			return
		}

		if *receivedChunk != chunk {
			t.Errorf("RecvChunk: got %v, expected %v", *receivedChunk, chunk)
			return
		}

		err = subscription.Accept(ctx)
		if err != nil {
			t.Errorf("subscription.Accept(): %v", err)
			return
		}
	})

	// Give the query a chance to fire and fail if it doesn't delay properly
	time.Sleep(1 * time.Millisecond)

	err := pub.SendChunk(ctx, chunk)
	if err != nil {
		t.Fatalf("SendChunk: %v", err)
	}
}

func TestSubscriberHedgeWorks(t *testing.T) {
	t.Parallel()

	broker := NewChunkBroker(func(
		ctx context.Context,
		currentHashes map[types.Slot]string,
		minSequenceNumber types.SequenceNumber,
		trigger SubscriptionTrigger,
	) (*database.Chunk, error) {
		switch trigger.StreamHash {
		case "s1":
			return alwaysExists(ctx, currentHashes, minSequenceNumber, trigger)
		case "s2":
			return neverExists(ctx, currentHashes, minSequenceNumber, trigger)
		default:
			return alwaysFails(ctx, currentHashes, minSequenceNumber, trigger)
		}
	}, nil, nil)
	broker.SetSwitchingEnabled(false)

	pub := broker.Publisher()

	sub1 := broker.NewSubscriber()
	sub2 := broker.NewSubscriber()
	sub3 := broker.NewSubscriber()

	chunk := database.Chunk{
		SequenceNumber: 1,
		StreamID:       1,
		Slot:           0,
		Data:           "first",
		HashSoFar:      "s1",
		PreviousHash:   "",
		Sender:         "S",
		Receiver:       "R",
	}

	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()

	wg := sync.WaitGroup{}
	defer wg.Wait()

	activeCount := atomic.Int32{}

	activeCount.Add(1)
	wg.Go(func() {
		defer activeCount.Add(-1)

		subscription := sub1.Subscribe(
			ctx,
			SubscriptionTrigger{StreamHash: "s2", Slot: chunk.Slot},
			0,
		)

		// Should fail immediately
		_, err := subscription.Recv(ctx)

		if !errors.Is(err, ErrUndeliverable) {
			t.Errorf("RecvChunk: expected err=%v, got %v instead", ErrUndeliverable, err)
			return
		}
	})

	activeCount.Add(1)
	wg.Go(func() {
		defer activeCount.Add(-1)

		subscription := sub2.Subscribe(
			ctx,
			SubscriptionTrigger{StreamHash: "s1", Slot: chunk.Slot},
			0,
		)

		// Should succeed immediately
		receivedChunk, err := subscription.Recv(ctx)

		if err != nil {
			t.Errorf("RecvChunk: %v", err)
			return
		}

		if *receivedChunk != chunk {
			t.Errorf("RecvChunk: got %v, expected %v", *receivedChunk, chunk)
			return
		}

		err = subscription.Accept(ctx)
		if err != nil {
			t.Errorf("subscription.Accept(): %v", err)
			return
		}
	})

	activeCount.Add(1)
	wg.Go(func() {
		defer activeCount.Add(-1)

		// Should fail with errHedgeTest immediately
		_, err := sub3.Subscribe(
			ctx,
			SubscriptionTrigger{StreamHash: "s3", Slot: chunk.Slot},
			0,
		).Recv(ctx)

		if !errors.Is(err, errHedgeTest) {
			t.Errorf("RecvChunk: expected err=%v, got %v instead", errHedgeTest, err)
		}
	})

	// Wait until only one subscriber (sub2) is left
	for range 500 {
		if activeCount.Load() <= 1 {
			break
		}

		time.Sleep(1 * time.Millisecond)
	}

	err := pub.SendChunk(ctx, chunk)
	if err != nil {
		t.Fatalf("SendChunk: %v", err)
	}
}

func TestSubscriberRequeriesOnExpiration(t *testing.T) {
	t.Parallel()

	var queryCalls atomic.Int32
	hedge := func(
		ctx context.Context,
		currentHashes map[types.Slot]string,
		minSequenceNumber types.SequenceNumber,
		trigger SubscriptionTrigger,
	) (*database.Chunk, error) {
		return &database.Chunk{SequenceNumber: types.SequenceNumber(queryCalls.Add(1))}, nil
	}

	broker := NewChunkBroker(hedge, nil, nil)
	broker.SetSwitchingEnabled(false)

	pub := broker.Publisher()

	chunk1 := database.Chunk{
		SequenceNumber: 1,
		StreamID:       1,
		Slot:           0,
		Data:           "first",
		HashSoFar:      "s1",
		PreviousHash:   "",
		Sender:         "S",
		Receiver:       "R",
	}
	chunk2 := chunk1
	chunk2.SequenceNumber = 2

	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()

	wg := sync.WaitGroup{}
	defer wg.Wait()

	sub := broker.NewSubscriber()

	wg.Go(func() {
		subscription := sub.Subscribe(
			ctx,
			SubscriptionTrigger{StreamHash: "s1", Slot: chunk2.Slot},
			10*time.Millisecond,
		)

		receivedChunk, err := subscription.Recv(ctx)
		if err != nil {
			t.Errorf("RecvChunk: %v", err)
			return
		}
		if !receivedChunk.Equal(chunk2) {
			t.Errorf("RecvChunk: got %+v, want %+v", *receivedChunk, chunk2)
			return
		}

		err = subscription.Accept(ctx)
		if err != nil {
			t.Errorf("subscription.Accept(): %v", err)
			return
		}
	})

	for broker.HedgeHelper().TotalSubscriptions() < 1 {
		if ctx.Err() != nil {
			t.Fatalf("context error: %v", context.Cause(ctx))
		}

		time.Sleep(1 * time.Millisecond)
	}

	broker.HedgeHelper().OnChunkSent(&chunk1, types.ConversationReplayID(999))

	for range 500 {
		if queryCalls.Load() >= 2 {
			break
		}

		time.Sleep(1 * time.Millisecond)
	}

	if err := pub.SendChunk(ctx, chunk2); err != nil {
		t.Fatalf("SendChunk: %v", err)
	}

	if calls := queryCalls.Load(); calls != 2 {
		t.Fatalf("query ran %d times, want 2", calls)
	}
}

func TestSubscriptionTriggerCheck(t *testing.T) {
	t.Parallel()

	chunk := database.Chunk{
		SequenceNumber: 123,
		StreamID:       1,
		Slot:           0,
		MsgNumber:      3,
		ChunkNumber:    7,
		Data:           "data",
		HashSoFar:      "s1",
		PreviousHash:   "",
		Sender:         "S",
		Receiver:       "R",
	}

	tests := []struct {
		name           string
		trigger        SubscriptionTrigger
		expectedResult bool
	}{
		{
			name:           "stream hash trigger",
			trigger:        SubscriptionTrigger{StreamHash: "s1", Slot: chunk.Slot},
			expectedResult: true,
		},
		{
			name:           "stream hash trigger (wrong hash)",
			trigger:        SubscriptionTrigger{StreamHash: "s999", Slot: chunk.Slot},
			expectedResult: false,
		},
		{
			name:           "stream hash trigger (wrong slot)",
			trigger:        SubscriptionTrigger{StreamHash: "s1", Slot: chunk.Slot + 1},
			expectedResult: false,
		},
		{
			name: "sender/receiver trigger",
			trigger: SubscriptionTrigger{
				Slot:        chunk.Slot,
				Sender:      "S",
				Receiver:    "R",
				MsgNumber:   3,
				ChunkNumber: 7,
			},
			expectedResult: true,
		},
		{
			name: "sender/receiver trigger (wrong sender/receiver)",
			trigger: SubscriptionTrigger{
				Slot:        chunk.Slot,
				Sender:      "R",
				Receiver:    "S",
				MsgNumber:   3,
				ChunkNumber: 7,
			},
			expectedResult: false,
		},
		{
			name: "sender/receiver trigger (wrong chunk number)",
			trigger: SubscriptionTrigger{
				Slot:        chunk.Slot,
				Sender:      "S",
				Receiver:    "R",
				MsgNumber:   3,
				ChunkNumber: 999,
			},
			expectedResult: false,
		},
		{
			name: "sender/receiver trigger (wrong message number)",
			trigger: SubscriptionTrigger{
				Slot:        chunk.Slot,
				Sender:      "S",
				Receiver:    "R",
				MsgNumber:   999,
				ChunkNumber: 7,
			},
			expectedResult: false,
		},
		{
			name: "sender/receiver trigger (wrong slot)",
			trigger: SubscriptionTrigger{
				Slot:        chunk.Slot + 1,
				Sender:      "S",
				Receiver:    "R",
				MsgNumber:   3,
				ChunkNumber: 7,
			},
			expectedResult: false,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			result := test.trigger.Check(&chunk)

			if result != test.expectedResult {
				t.Errorf("SubscriptionTrigger.Check: expected %v, got %v", test.expectedResult, result)
			}
		})
	}
}
