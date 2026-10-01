package broker

import (
	"testing"

	"github.com/ivknv/netpb/internal/replay/broker/internal"
	"github.com/ivknv/netpb/pkg/database"
	"github.com/ivknv/netpb/pkg/types"
)

func TestHedgeHelperNotification(t *testing.T) {
	t.Parallel()

	helper := internal.NewHedgeHelper()

	chunk := database.Chunk{
		SequenceNumber:   123,
		Slot:             0,
		Data:             "first",
		HashSoFar:        "s1",
		PreviousHash:     "",
		Sender:           "S",
		Receiver:         "R",
	}

	replayID := types.ConversationReplayID(1)
	ch := helper.Subscribe(chunk.SequenceNumber, replayID)
	select {
	case <-ch:
		t.Fatal("Subscribe: channel is already closed")
	default:
	}

	if totalSubs := helper.TotalSubscriptions(); totalSubs != 1 {
		t.Fatalf("helper.TotalSubscriptions: expected 1, got %v", totalSubs)
	}

	helper.OnChunkSent(&chunk)
	if lastSequenceNumber := helper.LastSequenceNumber(); lastSequenceNumber != chunk.SequenceNumber {
		t.Fatalf("LastSequenceNumber: expected %v, got %v instead", chunk.SequenceNumber, lastSequenceNumber)
	}

	if totalSubs := helper.TotalSubscriptions(); totalSubs != 0 {
		t.Fatalf("helper.TotalSubscriptions: expected 0, got %v", totalSubs)
	}

	select {
	case <-ch:
	default:
		t.Fatal("Subscribe: expected the channel to be closed after OnChunkSent()")
	}

	ch = helper.Subscribe(1, replayID)
	select {
	case <-ch:
	default:
		t.Fatal("Subscribe: expected the channel to be closed for seqnum=1 after OnChunkSent()")
	}

	if totalSubs := helper.TotalSubscriptions(); totalSubs != 0 {
		t.Fatalf("helper.TotalSubscriptions: expected 0, got %v", totalSubs)
	}
}
