package replaytests

import (
	"context"
	"fmt"
	"math/rand/v2"
	"testing"
	"time"

	"github.com/ivknv/netpb/internal/common"
	"github.com/ivknv/netpb/internal/common/playbookgenerator"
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
		EndOfConversation().Chunk("", true).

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
		EndOfConversation().Chunk("", true).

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
		EndOfConversation().Chunk("", true).
		List()

	testPlaybook2 = common.NewChunkListBuilder().
		ConversationID(1).
			Slot(0).
				From("client").To("server").Chunk("->123456", true).
				From("server").To("client").Chunk("<-654321", true).
				From("client").To("server").Chunk("->111111", true).
				From("server").To("client").Chunk("<-000000", true).
		EndOfConversation().Chunk("", true).

		ConversationID(2).
			Slot(0).
				From("client").To("server").Chunk("->123456", true).
				From("server").To("client").Chunk("<-654321", true).
				From("client").To("server").Chunk("->111111", true).
				From("server").To("client").Chunk("<-000000", true).
		EndOfConversation().Chunk("", true).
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
			Chunk("<-7", true).EndOfConversation().Chunk("", true).
		ConversationID(2).Slot(0).From("server").To("client").
			Chunk("<-70", true).EndOfConversation().Chunk("", true).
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
			Chunk("->6", true).EndOfStream().Chunk("", true).
		ConversationID(2).Slot(1).From("client").To("server").
			Chunk("->60", true).EndOfStream().Chunk("", true).
		ConversationID(1).Slot(2).From("server").To("client").
			Chunk("<-7", true).EndOfConversation().Chunk("", true).
		ConversationID(2).Slot(2).From("server").To("client").
			Chunk("<-70", true).EndOfConversation().Chunk("", true).
		List()

	closeSlotTestPlaybook = common.NewChunkListBuilder().
		ConversationID(1).
			Slot(0).From("S").To("R").
				Chunk("first", true).
				Chunk("second", true).
		EndOfConversation().Chunk("", true).
		ConversationID(2).
			Slot(0).From("S").To("R").
				Chunk("first", true).
		EndOfConversation().Chunk("", true).
		List()

	basicConversationSwitchTestPlaybook = common.NewChunkListBuilder().
		ConversationID(1).
			Slot(0).From("S").To("R").
				Chunk("first", false).
				Chunk("second", true).
		EndOfConversation().Chunk("", true).

		ConversationID(2).
			Slot(0).From("S").To("R").
				Chunk("first", false).
				Chunk("third", true).
		EndOfConversation().Chunk("", true).

		ConversationID(3).
			Slot(0).From("S").To("R").
				Chunk("first", false).
				Chunk("fourth", false).
				Chunk("fifth", true).
		EndOfConversation().Chunk("", true).
		List()

	multiSlotTestPlaybook = common.NewChunkListBuilder().
		ConversationID(1).
			Slot(1).From("client").To("server").
				Chunk("request A1", false).
				Chunk("request A2", false).
				Chunk("request A3", true).
			EndOfStream().Chunk("", true).
			Slot(2).From("server").To("client").
				Chunk("response A1", false).
				Chunk("response A2", false).
				Chunk("response A3", true).
		EndOfConversation().Chunk("", true).
		ConversationID(2).
			Slot(1).From("client").To("server").
				Chunk("request A1", false).
				Chunk("request A2", true).
				Chunk("request B1", false).
				Chunk("request B2", false).
				Chunk("request B3", true).
			EndOfStream().Chunk("", true).
			Slot(2).From("server").To("client").
				Chunk("response A1", false).
				Chunk("response A2", true).
				Chunk("response B1", false).
				Chunk("response B2", false).
				Chunk("response B3", true).
		EndOfConversation().Chunk("", true).
		ConversationID(3).
			Slot(1).From("client").To("server").
				Chunk("request A1", false).
				Chunk("request A2", true).
				Chunk("request B1", false).
				Chunk("request B2", false).
				Chunk("request B3", true).
			EndOfStream().Chunk("", true).
			Slot(2).From("server").To("client").
				Chunk("response A1", false).
				Chunk("response A2", true).
				Chunk("response B1", false).
				Chunk("response B2", false).
				Chunk("response B3", true).
		EndOfConversation().Chunk("", true).
		List()

	testPlaybookError1 = common.NewChunkListBuilder().
		ConversationID(1).Slot(0).From("peer2").To("peer1").Chunk("A", true).
		ConversationID(2).Slot(0).From("peer2").To("peer1").Chunk("A", true).
		ConversationID(1).Slot(0).From("peer1").To("peer2").Chunk("B", true).
			EndOfConversation().Chunk("", true).
		ConversationID(2).Slot(0).From("peer1").To("peer2").Chunk("C", true).
			EndOfConversation().Chunk("", true).
		List()

	testPlaybookError2 = common.NewChunkListBuilder().
		ConversationID(1).Slot(0).From("peer2").To("peer1").Chunk("A", true).
		ConversationID(2).Slot(0).From("peer2").To("peer1").Chunk("A", true).
		ConversationID(3).Slot(0).From("peer2").To("peer1").Chunk("A", true).
		ConversationID(3).Slot(0).From("peer1").To("peer2").Chunk("B1", true).
			EndOfConversation().Chunk("", true).
		ConversationID(2).Slot(0).From("peer1").To("peer2").Chunk("B2", true).
			EndOfConversation().Chunk("", true).
		ConversationID(1).Slot(0).From("peer1").To("peer2").Chunk("B2", true).
			EndOfConversation().Chunk("", true).
		List()

	testPlaybookError3 = common.NewChunkListBuilder().
		ConversationID(1).Slot(0).From("peer2").To("peer1").Chunk("A", true).
		ConversationID(2).Slot(0).From("peer2").To("peer1").Chunk("A", true).
		ConversationID(3).Slot(0).From("peer2").To("peer1").Chunk("A", true).
		ConversationID(3).Slot(0).From("peer2").To("peer1").Chunk("B", true).
		ConversationID(2).Slot(0).From("peer2").To("peer1").Chunk("B", true).
		ConversationID(1).Slot(0).From("peer2").To("peer1").Chunk("B", true).
		ConversationID(1).Slot(0).From("peer1").To("peer2").Chunk("1", true).
			EndOfConversation().Chunk("", true).
		ConversationID(3).Slot(0).From("peer1").To("peer2").Chunk("2", true).
			EndOfConversation().Chunk("", true).
		ConversationID(2).Slot(0).From("peer1").To("peer2").Chunk("3", true).
			EndOfConversation().Chunk("", true).
		List()

	testPlaybookError4 = common.NewChunkListBuilder().
		ConversationID(1).Slot(0).From("peer1").To("peer2").Chunk("A", true).
		ConversationID(2).Slot(0).From("peer1").To("peer2").Chunk("A", true).
			EndOfConversation().Chunk("", true).
		ConversationID(1).Slot(0).From("peer1").To("peer2").Chunk("B", true).
			EndOfConversation().Chunk("", true).
		List()

	testPlaybookError5 = common.NewChunkListBuilder().
		ConversationID(1).Slot(0).From("peer2").To("peer1").Chunk("A", true).
		ConversationID(2).Slot(0).From("peer2").To("peer1").Chunk("A", true).
		ConversationID(3).Slot(0).From("peer2").To("peer1").Chunk("A", true).
		ConversationID(3).Slot(0).From("peer1").To("peer2").Chunk("B1", true).
		ConversationID(3).Slot(0).From("peer1").To("peer2").Chunk("C1", true).
		ConversationID(2).Slot(0).From("peer1").To("peer2").Chunk("B2", true).
		ConversationID(2).Slot(0).From("peer1").To("peer2").Chunk("C1", true).
		ConversationID(2).Slot(0).EndOfConversation().Chunk("", true).
		ConversationID(1).Slot(0).From("peer1").To("peer2").Chunk("B2", true).
		ConversationID(1).Slot(0).From("peer1").To("peer2").Chunk("C2", true).
		ConversationID(3).Slot(0).EndOfConversation().Chunk("", true).
		ConversationID(1).Slot(0).EndOfConversation().Chunk("", true).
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
		{
			name:        "error1",
			senderRoles: []types.Sender{"peer1"},
			chunks:      testPlaybookError1,
		},
		{
			name:        "error1_reverse",
			senderRoles: []types.Sender{"peer2"},
			chunks:      testPlaybookError1,
		},
		{
			name:        "error2",
			senderRoles: []types.Sender{"peer1"},
			chunks:      testPlaybookError2,
		},
		{
			name:        "error2_reverse",
			senderRoles: []types.Sender{"peer2"},
			chunks:      testPlaybookError2,
		},
		{
			name:        "error3",
			senderRoles: []types.Sender{"peer1"},
			chunks:      testPlaybookError3,
		},
		{
			name:        "error3_reverse",
			senderRoles: []types.Sender{"peer2"},
			chunks:      testPlaybookError3,
		},
		{
			name:        "error4",
			senderRoles: []types.Sender{"peer1"},
			chunks:      testPlaybookError4,
		},
		{
			name:        "error4_reverse",
			senderRoles: []types.Sender{"peer2"},
			chunks:      testPlaybookError4,
		},
		{
			name:        "error5",
			senderRoles: []types.Sender{"peer1"},
			chunks:      testPlaybookError5,
		},
		{
			name:        "error5_reverse",
			senderRoles: []types.Sender{"peer2"},
			chunks:      testPlaybookError5,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()

			ctx, cancel := context.WithTimeout(context.Background(), 1 * time.Second)
			defer cancel()

			tester := NewReplayTester(test.chunks, test.senderRoles)
			if err := tester.Run(ctx); err != nil {
				t.Fatalf("ReplayTester: %v", err)
			}
		})
	}
}

func TestChunkBrokerGeneratedHalfDuplexReplay(t *testing.T) {
	t.Parallel()

	charset := "ABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789"

	specs := []playbookgenerator.HalfDuplexPlaybookSpec{
		playbookgenerator.HalfDuplexPlaybookSpec{
			ChunkSize:         16,
			ConversationCount: 200,
			MinMsgCount:       1,
			MaxMsgCount:       10,
			MinMsgLength:      2,
			MaxMsgLength:      32,
			MinSlot:           0,
			MaxSlot:           0,
			MixStreams:        true,
			PeerCount:         4,
			CloneCount:        50,
			MutationChance:    0.75,
			MaxMutations:      3,
			Charset:           charset,
		},
		playbookgenerator.HalfDuplexPlaybookSpec{
			ChunkSize:         16,
			ConversationCount: 50,
			MinMsgCount:       1,
			MaxMsgCount:       10,
			MinMsgLength:      2,
			MaxMsgLength:      32,
			MinSlot:           0,
			MaxSlot:           0,
			MixStreams:        false,
			PeerCount:         4,
			CloneCount:        50,
			MutationChance:    0.5,
			MaxMutations:      1,
			Charset:           charset,
		},
		playbookgenerator.HalfDuplexPlaybookSpec{
			ChunkSize:         16,
			ConversationCount: 5,
			MinMsgCount:       1,
			MaxMsgCount:       10,
			MinMsgLength:      2,
			MaxMsgLength:      32,
			MinSlot:           0,
			MaxSlot:           0,
			MixStreams:        true,
			PeerCount:         4,
			CloneCount:        5,
			MutationChance:    0.5,
			MaxMutations:      1,
			Charset:           charset,
		},
	}

	seedCount := 1000
	batchSize := 50
	batchCount := seedCount / batchSize

	for i, spec := range specs {
		for batchIndex := range batchCount {
			t.Run(fmt.Sprintf("%d_batch_%d", i+1, batchIndex+1), func(t *testing.T) {
				for seedIndex := range batchSize {
					seed := [2]uint64{}
					seed[0] = uint64(batchIndex * 50 + seedIndex)
					seed[1] = seed[0] + 1

					t.Run(fmt.Sprintf("seed_%d_%d", seed[0], seed[1]), func(t *testing.T) {
						t.Parallel()

						rng := rand.New(rand.NewPCG(seed[0], seed[1]))

						playbook := playbookgenerator.GenerateHalfDuplexPlaybook(rng, spec)
						playbookgenerator.FinalizeChunks(playbook)

						// Consider only odd peers as senders for the test
						senderRoles := make([]types.Sender, spec.PeerCount / 2)
						for j := range senderRoles {
							senderRoles[j] = types.Sender(fmt.Sprintf("peer%d", 2 * j + 1))
						}

						ctx, cancel := context.WithTimeout(context.Background(), 5 * time.Second)
						defer cancel()

						tester := NewReplayTester(playbook, senderRoles)
						if err := tester.Run(ctx); err != nil {
							t.Fatalf("ReplayTester: %v", err)
						}
					})
				}
			})

			batchIndex++
		}
	}
}

func TestChunkBrokerGeneratedFullDuplexReplay(t *testing.T) {
	t.Parallel()

	charset := "ABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789"

	specs := []playbookgenerator.FullDuplexPlaybookSpec{
		playbookgenerator.FullDuplexPlaybookSpec{
			ChunkSize:         4,
			ConversationCount: 50,
			MinMsgCount:       1,
			MaxMsgCount:       10,
			MinMsgLength:      1,
			MaxMsgLength:      16,
			InputSlot:         1,
			OutputSlot:        2,
			PeerCount:         2,
			CloneCount:        10,
			MutationChance:    0.5,
			MaxMutations:      3,
			Charset:           charset,
		},
		playbookgenerator.FullDuplexPlaybookSpec{
			ChunkSize:         8,
			ConversationCount: 20,
			MinMsgCount:       1,
			MaxMsgCount:       10,
			MinMsgLength:      1,
			MaxMsgLength:      16,
			InputSlot:         1,
			OutputSlot:        2,
			PeerCount:         1,
			CloneCount:        5,
			MutationChance:    0.0,
			MaxMutations:      0,
			Charset:           charset,
		},
		playbookgenerator.FullDuplexPlaybookSpec{
			ChunkSize:         7,
			ConversationCount: 20,
			MinMsgCount:       1,
			MaxMsgCount:       10,
			MinMsgLength:      1,
			MaxMsgLength:      16,
			InputSlot:         1,
			OutputSlot:        2,
			PeerCount:         4,
			CloneCount:        5,
			MutationChance:    0.0,
			MaxMutations:      0,
			Charset:           charset,
		},
	}

	seedCount := 1000
	batchSize := 50
	batchCount := seedCount / batchSize

	for i, spec := range specs {
		for batchIndex := range batchCount {
			t.Run(fmt.Sprintf("%d_batch_%d", i+1, batchIndex+1), func(t *testing.T) {
				for seedIndex := range batchSize {
					seed := [2]uint64{}
					seed[0] = uint64(batchIndex * 50 + seedIndex)
					seed[1] = seed[0] + 1

					t.Run(fmt.Sprintf("seed_%d_%d", seed[0], seed[1]), func(t *testing.T) {
						t.Parallel()

						rng := rand.New(rand.NewPCG(seed[0], seed[1]))

						playbook := playbookgenerator.GenerateFullDuplexPlaybook(rng, spec)
						playbookgenerator.FinalizeChunks(playbook)

						// Consider only odd peers as senders for the test
						senderRoles := []types.Sender{}
						for i := range spec.PeerCount {
							senderRoles = append(senderRoles, types.Sender(fmt.Sprintf("peer%d/1", i + 1)))
						}

						ctx, cancel := context.WithTimeout(context.Background(), 5 * time.Second)
						defer cancel()

						tester := NewReplayTester(playbook, senderRoles)
						if err := tester.Run(ctx); err != nil {
							t.Fatalf("ReplayTester: %v", err)
						}
					})
				}
			})
		}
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
			name:        "multi_slot_playbook_reverse",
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
			if err := tester.Run(ctx); err != nil {
				t.Fatalf("ReplayTester: %v", err)
			}
		})
	}
}
