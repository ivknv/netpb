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
	ctx context.Context,
	previousHash string,
	minSequenceNumber types.SequenceNumber,
	slot types.Slot,
	trigger SubscriptionTrigger,
) (types.SequenceNumber, error) {
	return 0, nil
}

func alwaysExists(
	ctx context.Context,
	previousHash string,
	minSequenceNumber types.SequenceNumber,
	slot types.Slot,
	trigger SubscriptionTrigger,
) (types.SequenceNumber, error) {
	return 123, nil
}

func alwaysFails(
	ctx context.Context,
	previousHash string,
	minSequenceNumber types.SequenceNumber,
	slot types.Slot,
	trigger SubscriptionTrigger,
) (types.SequenceNumber, error) {
	return 0, errHedgeTest
}

func TestHedgingSubscriberHedgeDelayWorks(t *testing.T) {
	helper := NewHedgeHelper()
	broker := NewChunkBroker(helper.OnChunkSent)
	pub, sub := broker.Publisher(), broker.NewSubscriber()
	defer sub.Close()

	hedgedSub := NewHedgingSubscriber(sub, alwaysFails, helper)

	chunk := database.Chunk{
		Slot:             0,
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
		receivedChunk, err := hedgedSub.RecvChunk(
			ctx,
			chunk.Slot,
			SubscriptionTrigger{StreamHash: "s1"},
			time.Second,
		)
		if err != nil {
			t.Errorf("RecvChunk: %v", err)
			return
		}

		if receivedChunk == nil {
			t.Error("RecvChunk: got nil chunk")
		} else if *receivedChunk != chunk {
			t.Errorf("RecvChunk: got %v, expected %v", *receivedChunk, chunk)
		}
	})

	// Give the query a chance to fire and fail if it doesn't delay properly
	time.Sleep(1 * time.Millisecond)

	err := pub.SendChunk(ctx, chunk)
	if err != nil {
		t.Fatalf("SendChunk: %v", err)
	}
}

func TestHedgingSubscriberHedgeWorks(t *testing.T) {
	helper := NewHedgeHelper()
	broker := NewChunkBroker(helper.OnChunkSent)
	pub := broker.Publisher()

	sub1 := broker.NewSubscriber()
	sub2 := broker.NewSubscriber()
	sub3 := broker.NewSubscriber()

	defer sub1.Close()
	defer sub2.Close()
	defer sub3.Close()

	hedgedSub1 := NewHedgingSubscriber(sub1, neverExists, helper)
	hedgedSub2 := NewHedgingSubscriber(sub2, alwaysExists, helper)
	hedgedSub3 := NewHedgingSubscriber(sub3, alwaysFails, helper)

	chunk := database.Chunk{
		Slot:             0,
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

	activeCount := atomic.Int32{}

	activeCount.Add(1)
	wg.Go(func() {
		defer activeCount.Add(-1)

		// Should fail immediately
		_, err := hedgedSub1.RecvChunk(
			ctx,
			chunk.Slot,
			SubscriptionTrigger{StreamHash: "s1"},
			0,
		)

		if !errors.Is(err, ErrHedgeNoMatch) {
			t.Errorf("RecvChunk: expected err=%v, got %v instead", ErrHedgeNoMatch, err)
			return
		}
	})

	activeCount.Add(1)
	wg.Go(func() {
		defer activeCount.Add(-1)

		// Should succeed immediately
		receivedChunk, err := hedgedSub2.RecvChunk(
			ctx,
			chunk.Slot,
			SubscriptionTrigger{StreamHash: "s1"},
			0,
		)

		if err != nil {
			t.Errorf("RecvChunk: %v", err)
			return
		}

		if receivedChunk == nil {
			t.Error("RecvChunk: got nil chunk")
		} else if *receivedChunk != chunk {
			t.Errorf("RecvChunk: got %v, expected %v", *receivedChunk, chunk)
		}
	})

	activeCount.Add(1)
	wg.Go(func() {
		defer activeCount.Add(-1)

		// Should fail with errHedgeTest immediately
		_, err := hedgedSub3.RecvChunk(
			ctx,
			chunk.Slot,
			SubscriptionTrigger{StreamHash: "s1"},
			0,
		)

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

func TestHedgingSubscriberRequeriesOnExpiration(t *testing.T) {
	helper := NewHedgeHelper()
	broker := NewChunkBroker(helper.OnChunkSent)
	pub := broker.Publisher()

	chunk1 := database.Chunk{
		SequenceNumber:   1,
		Slot:             0,
		Data:             "first",
		HashSoFar:        "s1",
		PreviousHash:     "",
		ConversationHash: "h1",
		Sender:           "S",
		Receiver:         "R",
	}
	chunk2 := chunk1
	chunk2.SequenceNumber = 2

	var queryCalls atomic.Int32
	hedge := func(
		ctx context.Context,
		previousHash string,
		minSequenceNumber types.SequenceNumber,
		slot types.Slot,
		trigger SubscriptionTrigger,
	) (types.SequenceNumber, error) {
		return types.SequenceNumber(queryCalls.Add(1)), nil
	}

	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()

	wg := sync.WaitGroup{}
	defer wg.Wait()

	sub := NewHedgingSubscriber(broker.NewSubscriber(), hedge, helper)
	defer sub.Close()

	wg.Go(func() {
		receivedChunk, err := sub.RecvChunk(
			ctx,
			chunk2.Slot,
			SubscriptionTrigger{StreamHash: "s1"},
			10*time.Millisecond,
		)
		if err != nil {
			t.Errorf("RecvChunk: %v", err)
			return
		}
		if receivedChunk == nil || !receivedChunk.Equal(chunk2) {
			t.Errorf("RecvChunk: got %v, want %v", receivedChunk, chunk2)
		}
	})

	for helper.TotalSubscriptions() < 1 {
		if ctx.Err() != nil {
			t.Fatalf("context error: %v", context.Cause(ctx))
		}

		time.Sleep(1 * time.Millisecond)
	}

	helper.OnChunkSent(&chunk1, types.ConversationReplayID(999))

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
	chunk := database.Chunk{
		SequenceNumber:   123,
		Slot:             0,
		MsgNumber:        3,
		ChunkNumber:      7,
		Data:             "data",
		HashSoFar:        "s1",
		PreviousHash:     "",
		ConversationHash: "h1",
		Sender:           "S",
		Receiver:         "R",
	}

	tests := []struct {
		name           string
		trigger        SubscriptionTrigger
		expectedResult bool
	}{
		{
			name:           "stream hash trigger",
			trigger:        SubscriptionTrigger{StreamHash: "s1"},
			expectedResult: true,
		},
		{
			name:           "stream hash trigger (wrong hash)",
			trigger:        SubscriptionTrigger{StreamHash: "s999"},
			expectedResult: false,
		},
		{
			name: "sender/receiver trigger",
			trigger: SubscriptionTrigger{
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
				Sender:      "S",
				Receiver:    "R",
				MsgNumber:   999,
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
