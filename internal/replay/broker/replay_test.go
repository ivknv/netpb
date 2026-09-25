package broker

import (
	"context"
	"fmt"
	"iter"
	"math/rand/v2"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/ivknv/netpb/internal/common"
	"github.com/ivknv/netpb/internal/common/playbookgenerator"
	"github.com/ivknv/netpb/internal/replay/replaytester"
	"github.com/ivknv/netpb/pkg/database"
	"github.com/ivknv/netpb/pkg/types"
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
		{
			name:        "error6",
			senderRoles: []types.Sender{"peer1"},
			chunks:      testPlaybookError6,
		},
		{
			name:        "error6_reverse",
			senderRoles: []types.Sender{"peer2"},
			chunks:      testPlaybookError6,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()

			ctx, cancel := context.WithTimeout(context.Background(), 1 * time.Second)
			defer cancel()

			if err := runChunkBrokerReplayTest(ctx, test.chunks, test.senderRoles); err != nil {
				t.Fatalf("runChunkBrokerReplayTest: %v", err)
			}
		})
	}
}

func TestChunkBrokerGeneratedHalfDuplexReplay(t *testing.T) {
	t.Parallel()

	charset := "ABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789"

	specs := []playbookgenerator.HalfDuplexPlaybookSpec{
		{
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
		{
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
		{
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

						if err := runChunkBrokerReplayTest(ctx, playbook, senderRoles); err != nil {
							t.Fatalf("runChunkBrokerReplayTest: %v", err)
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
		{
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
		{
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
		{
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

						if err := runChunkBrokerReplayTest(ctx, playbook, senderRoles); err != nil {
							t.Fatalf("runChunkBrokerReplayTest: %v", err)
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

			if err := runChunkBrokerReplayTest(ctx, test.chunks, test.senderRoles); err != nil {
				t.Fatalf("runChunkBrokerReplayTest: %v", err)
			}
		})
	}
}

func runChunkBrokerReplayTest(parentCtx context.Context, chunks []database.Chunk, senderRoles []types.Sender) error {
	checkStateFunc := makeCheckStateQueryFunc(chunks)
	chunkQueryFunc := makeChunkQueryFunc(chunks, checkStateFunc)
	convQueryFunc := makeConversationQueryFunc(chunks)

	chunkBroker := NewChunkBroker(chunkQueryFunc, convQueryFunc, checkStateFunc)
	pub := chunkBroker.Publisher()

	setupWorkerFunc := func(ctx context.Context, peer1 types.PeerName, peer2 types.PeerName) (*replaytester.SetupResult, error) {
		subscriber := chunkBroker.NewSubscriber()

		handler := func(ctx context.Context, chunk *database.Chunk) (*replaytester.HandlerResult, error) {
			trigger := SubscriptionTrigger{
				Slot:        chunk.Slot,
				Sender:      chunk.Sender,
				Receiver:    chunk.Receiver,
				MsgNumber:   chunk.MsgNumber,
				ChunkNumber: chunk.ChunkNumber,
			}

			if slices.Contains(senderRoles, chunk.Sender) {
				trigger.StreamHash = chunk.HashSoFar
			}

			subscription := subscriber.Subscribe(ctx, trigger, 50*time.Millisecond)
			defer subscription.Reject()

			receivedChunk, err := subscription.Recv()

			if err != nil {
				return nil, fmt.Errorf(
					"RecvChunk replayID=%v, chunk=%+v: %w",
					subscriber.ReplayID(),
					chunk,
					err,
				)
			}

			if !trigger.Check(receivedChunk) || receivedChunk.PreviousHash != chunk.PreviousHash {
				return nil, fmt.Errorf(
					"got unexpected chunk: %+v, trigger: %+v, expected previous hash: %v",
					*receivedChunk,
					trigger,
					chunk.PreviousHash,
				)
			}

			subscription.Accept()
			return &replaytester.HandlerResult{
				EndOfMessage: receivedChunk.EndOfMessage,
				EndOfStream:  receivedChunk.EndOfStream,
				Hash:         receivedChunk.HashSoFar,
			}, nil
		}

		return &replaytester.SetupResult{
			ReplayID: subscriber.ReplayID(),
			Handler:  handler,
		}, nil
	}

	ctx, cancel := context.WithCancelCause(parentCtx)
	wg := sync.WaitGroup{}

	defer wg.Wait()
	defer cancel(nil)

	wg.Go(func() {
		for _, chunk := range chunks {
			err := pub.SendChunk(ctx, chunk)
			if err != nil {
				cancel(fmt.Errorf("SendChunk at SequenceNumber=%v: %w", chunk.SequenceNumber, err))
				return
			}
		}
	})

	err := replaytester.RunReplayTest(ctx, setupWorkerFunc, chunks)
	if err != nil {
		cancel(err)
	}

	wg.Wait()

	return context.Cause(ctx)
}

func makeChunkQueryFunc(chunks []database.Chunk, checkState CheckStateQueryFunc) ChunkQueryFunc {
	hashIndex := make(map[string][]database.Chunk)
	for _, chunk := range chunks {
		hashIndex[chunk.HashSoFar] = append(hashIndex[chunk.HashSoFar], chunk)
	}

	return func(
		ctx context.Context,
		currentHashes map[types.Slot]string,
		minSequenceNumber types.SequenceNumber,
		trigger SubscriptionTrigger,
	) (*database.Chunk, error) {
		var candidates iter.Seq[*database.Chunk]
		if trigger.StreamHash != "" {
			candidates = func(yield func(*database.Chunk) bool) {
				bucket := hashIndex[trigger.StreamHash]
				for i := range bucket {
					chunk := &bucket[i]
					if chunk.SequenceNumber < minSequenceNumber {
						continue
					}

					if !yield(chunk) {
						return
					}
				}
			}
		} else {
			candidates = func(yield func(*database.Chunk) bool) {
				if int(minSequenceNumber) > len(chunks) {
					return
				}

				offset := max(int(minSequenceNumber)-1, 0)
				for i := range chunks[offset:] {
					chunk := &chunks[offset+i]

					if !trigger.Check(chunk) {
						continue
					}

					if !yield(chunk) {
						return
					}
				}
			}
		}

		for chunk := range candidates {
			ok, err := checkState(ctx, types.ConversationID(chunk.StreamID), currentHashes)
			if err != nil {
				return nil, err
			}

			if !ok {
				continue
			}

			return new(*chunk), nil
		}

		return nil, nil
	}
}

func makeCheckStateQueryFunc(chunks []database.Chunk) CheckStateQueryFunc {
	type key struct {
		id types.ConversationID
		hash string
	}

	index := make(map[key]struct{})
	for i := range chunks {
		chunk := &chunks[i]
		index[key{id: types.ConversationID(chunk.StreamID), hash: chunk.HashSoFar}] = struct{}{}
	}

	return func(
		ctx context.Context,
		conversationID types.ConversationID,
		currentHashes map[types.Slot]string,
	) (bool, error) {
		for _, hash := range currentHashes {
			if hash == "" {
				continue
			}

			_, ok := index[key{id: conversationID, hash: hash}]
			if !ok {
				return false, nil
			}
		}

		return true, nil
	}
}

func makeConversationQueryFunc(chunks []database.Chunk) ConversationQueryFunc {
	index := make(map[types.ConversationID][]*database.Chunk)
	for i := range chunks {
		chunk := &chunks[i]
		index[types.ConversationID(chunk.StreamID)] = append(index[types.ConversationID(chunk.StreamID)], chunk)
	}

	return func(ctx context.Context, conversationID types.ConversationID) iter.Seq2[*database.Chunk, error] {
		return func(yield func(*database.Chunk, error) bool) {
			for _, chunk := range index[conversationID] {
				if !yield(new(*chunk), nil) {
					return
				}
			}
		}
	}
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

	testPlaybookError6 = common.NewChunkListBuilder().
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
)
