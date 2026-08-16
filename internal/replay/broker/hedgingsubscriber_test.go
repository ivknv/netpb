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
	subscriber Subscriber,
	slot types.Slot,
	trigger SubscriptionTrigger,
) (bool, error) {
	return false, nil
}

func alwaysExists(
	ctx context.Context,
	subscriber Subscriber,
	slot types.Slot,
	trigger SubscriptionTrigger,
) (bool, error) {
	return true, nil
}

func alwaysFails(
	ctx context.Context,
	subscriber Subscriber,
	slot types.Slot,
	trigger SubscriptionTrigger,
) (bool, error) {
	return false, errHedgeTest
}

func TestHedgingSubscriberHedgeDelayWorks(t *testing.T) {
	broker := NewChunkBroker(nil)
	pub, sub := broker.Publisher(), broker.NewSubscriber()
	defer sub.Close()

	hedgedSub := NewHedgingSubscriber(sub, alwaysFails)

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
			SubscriptionTrigger{Hash: "s1"},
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
	broker := NewChunkBroker(nil)
	pub := broker.Publisher()

	sub1 := broker.NewSubscriber()
	sub2 := broker.NewSubscriber()
	sub3 := broker.NewSubscriber()

	defer sub1.Close()
	defer sub2.Close()
	defer sub3.Close()

	hedgedSub1 := NewHedgingSubscriber(sub1, neverExists)
	hedgedSub2 := NewHedgingSubscriber(sub2, alwaysExists)
	hedgedSub3 := NewHedgingSubscriber(sub3, alwaysFails)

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
			SubscriptionTrigger{Hash: "s1"},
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
			SubscriptionTrigger{Hash: "s1"},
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
			SubscriptionTrigger{Hash: "s1"},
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
