package replaytests

import (
	"context"
	"testing"
	"time"

	"github.com/ivknv/netpb/internal/common"
	"github.com/ivknv/netpb/pkg/database"
	"github.com/ivknv/netpb/pkg/types"
)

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
		ConversationID(1).Slot(1).From("client").To("server").
			Chunk("->1", true).
		ConversationID(2).Slot(1).From("client").To("server").
			Chunk("->1", true).
		ConversationID(1).Slot(2).From("server").To("client").
			Chunk("<-2", true).
		ConversationID(2).Slot(2).From("server").To("client").
			Chunk("<-2", true).

		ConversationID(1).Slot(1).From("server").To("client").
			Chunk("->99", true).
		ConversationID(2).Slot(1).From("client").To("server").
			Chunk("->3", true).

		ConversationID(1).Slot(2).From("server").To("client").
			Chunk("<-4", true).
		ConversationID(2).Slot(2).From("server").To("client").
			Chunk("<-4", true).
		ConversationID(1).Slot(1).From("client").To("server").
			Chunk("->5", true).
		ConversationID(2).Slot(1).From("client").To("server").
			Chunk("->50", true).
		ConversationID(1).Slot(1).From("client").To("server").
			Chunk("->6", true).EndOfStream().
		ConversationID(2).Slot(1).From("client").To("server").
			Chunk("->60", true).EndOfStream().
		ConversationID(1).Slot(2).From("server").To("client").
			Chunk("<-7", true).EndOfStream().EndOfConversation().
		ConversationID(2).Slot(2).From("server").To("client").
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
			Slot(1).From("client").To("server").
				Chunk("request A1", false).
				Chunk("request A2", false).
				Chunk("request A3", true).
			EndOfStream().
			Slot(2).From("server").To("client").
				Chunk("response A1", false).
				Chunk("response A2", false).
				Chunk("response A3", true).
			EndOfStream().
		EndOfConversation().
		ConversationID(2).
			Slot(1).From("client").To("server").
				Chunk("request A1", false).
				Chunk("request A2", true).
				Chunk("request B1", false).
				Chunk("request B2", false).
				Chunk("request B3", true).
			EndOfStream().
			Slot(2).From("server").To("client").
				Chunk("response A1", false).
				Chunk("response A2", true).
				Chunk("response B1", false).
				Chunk("response B2", false).
				Chunk("response B3", true).
			EndOfStream().
		EndOfConversation().
		ConversationID(3).
			Slot(1).From("client").To("server").
				Chunk("request A1", false).
				Chunk("request A2", true).
				Chunk("request B1", false).
				Chunk("request B2", false).
				Chunk("request B3", true).
			EndOfStream().
			Slot(2).From("server").To("client").
				Chunk("response A1", false).
				Chunk("response A2", true).
				Chunk("response B1", false).
				Chunk("response B2", false).
				Chunk("response B3", true).
			EndOfStream().
		EndOfConversation().
		List()
)

func TestChunkBrokerHalfDuplexReplay(t *testing.T) {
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
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()

			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			defer cancel()

			tester := NewReplayTester(test.chunks, test.senderRoles)
			tester.Run(ctx, t)
		})
	}
}

func TestChunkBrokerFullDuplexReplay(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name        string
		senderRoles []types.Sender
		chunks      []database.Chunk
	}{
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
			senderRoles: []types.Sender{"server"},
			chunks:      multiSlotTestPlaybook,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()

			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			defer cancel()

			tester := NewReplayTester(test.chunks, test.senderRoles)
			tester.Run(ctx, t)
		})
	}
}
