package testplaybooks

import (
	"github.com/ivknv/netpb/pkg/common"
	"github.com/ivknv/netpb/pkg/types"
)

var (
	TestPlaybook1 = common.NewChunkListBuilder().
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

	TestPlaybook2 = common.NewChunkListBuilder().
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

	TestPlaybook3 = common.NewChunkListBuilder().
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

	TestPlaybook4 = common.NewChunkListBuilder().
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

	CloseSlotTestPlaybook = common.NewChunkListBuilder().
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

	BasicConversationSwitchTestPlaybook = common.NewChunkListBuilder().
						ConversationID(1).
						Slot(0).From("S").To("R").
						Chunk("first ", false).
						Chunk("second", true).
						EndOfConversation().Chunk("", true).
						ConversationID(2).
						Slot(0).From("S").To("R").
						Chunk("first ", false).
						Chunk("third", true).
						EndOfConversation().Chunk("", true).
						ConversationID(3).
						Slot(0).From("S").To("R").
						Chunk("first ", false).
						Chunk("fourth", false).
						Chunk("fifth", true).
						EndOfConversation().Chunk("", true).
						List()

	MultiSlotTestPlaybook = common.NewChunkListBuilder().
				ConversationID(1).
				Slot(1).From("client").To("server").
				Chunk("request  A1", false).
				Chunk("request  A2", false).
				Chunk("request  A3", true).
				EndOfStream().Chunk("", true).
				Slot(2).From("server").To("client").
				Chunk("response A1", false).
				Chunk("response A2", false).
				Chunk("response A3", true).
				EndOfConversation().Chunk("", true).
				ConversationID(2).
				Slot(1).From("client").To("server").
				Chunk("request  A1", false).
				Chunk("request  A2", true).
				Chunk("request  B1", false).
				Chunk("request  B2", false).
				Chunk("request  B3", true).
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
				Chunk("request  A1", false).
				Chunk("request  A2", true).
				Chunk("request  B1", false).
				Chunk("request  B2", false).
				Chunk("request  B3", true).
				EndOfStream().Chunk("", true).
				Slot(2).From("server").To("client").
				Chunk("response A1", false).
				Chunk("response A2", true).
				Chunk("response B1", false).
				Chunk("response B2", false).
				Chunk("response B3", true).
				EndOfConversation().Chunk("", true).
				List()

	TestPlaybookError1 = common.NewChunkListBuilder().
				ConversationID(1).Slot(0).From("peer2").To("peer1").Chunk("A", true).
				ConversationID(2).Slot(0).From("peer2").To("peer1").Chunk("A", true).
				ConversationID(1).Slot(0).From("peer1").To("peer2").Chunk("B", true).
				EndOfConversation().Chunk("", true).
				ConversationID(2).Slot(0).From("peer1").To("peer2").Chunk("C", true).
				EndOfConversation().Chunk("", true).
				List()

	TestPlaybookError2 = common.NewChunkListBuilder().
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

	TestPlaybookError3 = common.NewChunkListBuilder().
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

	TestPlaybookError4 = common.NewChunkListBuilder().
				ConversationID(1).Slot(0).From("peer1").To("peer2").Chunk("A", true).
				ConversationID(2).Slot(0).From("peer1").To("peer2").Chunk("A", true).
				EndOfConversation().Chunk("", true).
				ConversationID(1).Slot(0).From("peer1").To("peer2").Chunk("B", true).
				EndOfConversation().Chunk("", true).
				List()

	TestPlaybookError5 = common.NewChunkListBuilder().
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

	TestPlaybookError6 = common.NewChunkListBuilder().
				ConversationID(1).Slot(0).From("peer2").To("peer1").Chunk("A", true).
				ConversationID(2).Slot(0).From("peer2").To("peer1").Chunk("A", true).
				ConversationID(3).Slot(0).From("peer2").To("peer1").Chunk("A", true).
				ConversationID(4).Slot(0).From("peer2").To("peer1").Chunk("A", true).
				ConversationID(5).Slot(0).From("peer2").To("peer1").Chunk("A", true).
				ConversationID(1).Slot(0).From("peer1").To("peer2").Chunk("B", true).
				ConversationID(2).Slot(0).From("peer1").To("peer2").Chunk("B", true).
				ConversationID(3).Slot(0).From("peer1").To("peer2").Chunk("B", true).
				ConversationID(4).Slot(0).From("peer1").To("peer2").Chunk("B", true).
				ConversationID(5).Slot(0).From("peer2").To("peer1").Chunk("B", true).
				ConversationID(1).Slot(0).From("peer1").To("peer2").Chunk("C1", true).
				ConversationID(3).Slot(0).From("peer1").To("peer2").Chunk("C2", true).
				ConversationID(5).Slot(0).From("peer1").To("peer2").Chunk("C1", true).
				ConversationID(2).Slot(0).From("peer1").To("peer2").Chunk("C2", true).
				ConversationID(3).Slot(0).EndOfConversation().Chunk("", true).
				ConversationID(2).Slot(0).From("peer1").To("peer2").Chunk("C1", true).
				ConversationID(1).Slot(0).EndOfConversation().Chunk("", true).
				ConversationID(2).Slot(0).EndOfConversation().Chunk("", true).
				ConversationID(4).Slot(0).EndOfConversation().Chunk("", true).
				ConversationID(5).Slot(0).EndOfConversation().Chunk("", true).
				List()

	TestPlaybookError7 = common.NewChunkListBuilder().
				ConversationID(2).Slot(1).From("peer1/1").To("peer1/2").
				ConversationID(2).Slot(2).From("peer1/2").To("peer1/1").
				ConversationID(3).Slot(1).From("peer1/1").To("peer1/2").
				ConversationID(3).Slot(2).From("peer1/2").To("peer1/1").
				ConversationID(1).Slot(1).From("peer1/1").To("peer1/2").
				ConversationID(1).Slot(2).From("peer1/2").To("peer1/1").
				ConversationID(1).Slot(1).Chunk("A", true).
				ConversationID(1).Slot(2).Chunk("A", true).
				ConversationID(2).Slot(1).Chunk("A", true).
				ConversationID(2).Slot(1).Chunk("B", true).
				ConversationID(2).Slot(2).Chunk("A", true).
				ConversationID(2).Slot(2).Chunk("B", true).
				ConversationID(2).Slot(1).Chunk("C", true).
				ConversationID(1).Slot(1).Chunk("B", true).
				ConversationID(2).Slot(2).Chunk("C", true).
				ConversationID(1).Slot(2).Chunk("B", true).
				ConversationID(3).Slot(1).Chunk("A", true).
				ConversationID(3).Slot(2).Chunk("A", true).
				ConversationID(2).Slot(1).EndOfStream().Chunk("", true).
				ConversationID(2).Slot(2).EndOfConversation().Chunk("", true).
				ConversationID(3).Slot(1).EndOfStream().Chunk("", true).
				ConversationID(3).Slot(2).EndOfConversation().Chunk("", true).
				ConversationID(1).Slot(1).EndOfStream().Chunk("", true).
				ConversationID(1).Slot(2).EndOfConversation().Chunk("", true).
				List()

	TestMultiPeerPlaybook = common.NewChunkListBuilder().
				ConversationID(1).
				Slot(0).
				From("peer1").To("peer2").Chunk("A", true).
				From("peer2").To("peer1").Chunk("A", true).EndOfConversation().Chunk("", true).
				ConversationID(2).
				Slot(0).
				From("peer3").To("peer4").Chunk("B", true).
				From("peer4").To("peer3").Chunk("B", true).EndOfConversation().Chunk("", true).
				ConversationID(3).
				Slot(0).
				From("peer2").To("peer4").Chunk("C", true).
				From("peer4").To("peer2").Chunk("C", true).EndOfConversation().Chunk("", true).
				ConversationID(4).
				Slot(0).
				From("peer1").To("peer3").Chunk("D", true).
				From("peer3").To("peer1").Chunk("D", true).EndOfConversation().Chunk("", true).
				List()

	HalfDuplexPlaybooks = [][]types.Chunk{
		TestPlaybook1,
		TestPlaybook2,
		TestPlaybook3,
		CloseSlotTestPlaybook,
		BasicConversationSwitchTestPlaybook,
		TestPlaybookError1,
		TestPlaybookError2,
		TestPlaybookError3,
		TestPlaybookError4,
		TestPlaybookError5,
		TestPlaybookError6,
		TestMultiPeerPlaybook,
	}

	FullDuplexPlaybooks = [][]types.Chunk{TestPlaybook4, MultiSlotTestPlaybook, TestPlaybookError7}

	AllPlaybooks = func() [][]types.Chunk {
		result := [][]types.Chunk{}
		result = append(result, HalfDuplexPlaybooks...)
		result = append(result, FullDuplexPlaybooks...)

		return result
	}()
)
