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

	"github.com/ivknv/netpb/internal/replay/replaytester"
	"github.com/ivknv/netpb/internal/replay/testplaybooks"
	"github.com/ivknv/netpb/internal/replay/testplaybooks/playbookgenerator"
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
			chunks:      testplaybooks.CloseSlotTestPlaybook,
		},
		{
			name:        "close_slot_reverse",
			senderRoles: []types.Sender{"R"},
			chunks:      testplaybooks.CloseSlotTestPlaybook,
		},
		{
			name:        "conversation_switching",
			senderRoles: []types.Sender{"S"},
			chunks:      testplaybooks.BasicConversationSwitchTestPlaybook,
		},
		{
			name:        "conversation_switching_reverse",
			senderRoles: []types.Sender{"R"},
			chunks:      testplaybooks.BasicConversationSwitchTestPlaybook,
		},
		{
			name:        "playbook1",
			senderRoles: []types.Sender{"client"},
			chunks:      testplaybooks.TestPlaybook1,
		},
		{
			name:        "playbook1_reverse",
			senderRoles: []types.Sender{"server"},
			chunks:      testplaybooks.TestPlaybook1,
		},
		{
			name:        "playbook2",
			senderRoles: []types.Sender{"client"},
			chunks:      testplaybooks.TestPlaybook2,
		},
		{
			name:        "playbook2_reverse",
			senderRoles: []types.Sender{"server"},
			chunks:      testplaybooks.TestPlaybook2,
		},
		{
			name:        "playbook3",
			senderRoles: []types.Sender{"client"},
			chunks:      testplaybooks.TestPlaybook3,
		},
		{
			name:        "playbook3_reverse",
			senderRoles: []types.Sender{"server"},
			chunks:      testplaybooks.TestPlaybook3,
		},
		{
			name:        "error1",
			senderRoles: []types.Sender{"peer1"},
			chunks:      testplaybooks.TestPlaybookError1,
		},
		{
			name:        "error1_reverse",
			senderRoles: []types.Sender{"peer2"},
			chunks:      testplaybooks.TestPlaybookError1,
		},
		{
			name:        "error2",
			senderRoles: []types.Sender{"peer1"},
			chunks:      testplaybooks.TestPlaybookError2,
		},
		{
			name:        "error2_reverse",
			senderRoles: []types.Sender{"peer2"},
			chunks:      testplaybooks.TestPlaybookError2,
		},
		{
			name:        "error3",
			senderRoles: []types.Sender{"peer1"},
			chunks:      testplaybooks.TestPlaybookError3,
		},
		{
			name:        "error3_reverse",
			senderRoles: []types.Sender{"peer2"},
			chunks:      testplaybooks.TestPlaybookError3,
		},
		{
			name:        "error4",
			senderRoles: []types.Sender{"peer1"},
			chunks:      testplaybooks.TestPlaybookError4,
		},
		{
			name:        "error4_reverse",
			senderRoles: []types.Sender{"peer2"},
			chunks:      testplaybooks.TestPlaybookError4,
		},
		{
			name:        "error5",
			senderRoles: []types.Sender{"peer1"},
			chunks:      testplaybooks.TestPlaybookError5,
		},
		{
			name:        "error5_reverse",
			senderRoles: []types.Sender{"peer2"},
			chunks:      testplaybooks.TestPlaybookError5,
		},
		{
			name:        "error6",
			senderRoles: []types.Sender{"peer1"},
			chunks:      testplaybooks.TestPlaybookError6,
		},
		{
			name:        "error6_reverse",
			senderRoles: []types.Sender{"peer2"},
			chunks:      testplaybooks.TestPlaybookError6,
		},
		{
			name:        "multi_peer",
			senderRoles: []types.Sender{"peer1", "peer3"},
			chunks:      testplaybooks.TestMultiPeerPlaybook,
		},
		{
			name:        "multi_peer_reverse",
			senderRoles: []types.Sender{"peer2", "peer4"},
			chunks:      testplaybooks.TestMultiPeerPlaybook,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()

			ctx, cancel := context.WithTimeout(context.Background(), 1*time.Second)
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
					seed[0] = uint64(batchIndex*batchSize + seedIndex)
					seed[1] = seed[0] + 1

					t.Run(fmt.Sprintf("seed_%d_%d", seed[0], seed[1]), func(t *testing.T) {
						t.Parallel()

						rng := rand.New(rand.NewPCG(seed[0], seed[1]))

						playbook := playbookgenerator.GenerateHalfDuplexPlaybook(rng, spec)
						playbookgenerator.FinalizeChunks(playbook)

						// Consider only odd peers as senders for the test
						senderRoles := make([]types.Sender, spec.PeerCount/2)
						for j := range senderRoles {
							senderRoles[j] = types.Sender(fmt.Sprintf("peer%d", 2*j+1))
						}

						ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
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
					seed[0] = uint64(batchIndex*batchSize + seedIndex)
					seed[1] = seed[0] + 1

					t.Run(fmt.Sprintf("seed_%d_%d", seed[0], seed[1]), func(t *testing.T) {
						t.Parallel()

						rng := rand.New(rand.NewPCG(seed[0], seed[1]))

						playbook := playbookgenerator.GenerateFullDuplexPlaybook(rng, spec)
						playbookgenerator.FinalizeChunks(playbook)

						// Consider only odd peers as senders for the test
						senderRoles := []types.Sender{}
						for i := range spec.PeerCount {
							senderRoles = append(senderRoles, types.Sender(fmt.Sprintf("peer%d/1", i+1)))
						}

						ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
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
			chunks:      testplaybooks.TestPlaybook4,
		},
		{
			name:        "playbook4_reverse",
			senderRoles: []types.Sender{"server"},
			chunks:      testplaybooks.TestPlaybook4,
		},
		{
			name:        "multi_slot_playbook",
			senderRoles: []types.Sender{"client"},
			chunks:      testplaybooks.MultiSlotTestPlaybook,
		},
		{
			name:        "multi_slot_playbook_reverse",
			senderRoles: []types.Sender{"server"},
			chunks:      testplaybooks.MultiSlotTestPlaybook,
		},
		{
			name:        "error7",
			senderRoles: []types.Sender{"peer1/1"},
			chunks:      testplaybooks.TestPlaybookError7,
		},
		{
			name:        "error7_reverse",
			senderRoles: []types.Sender{"peer1/2"},
			chunks:      testplaybooks.TestPlaybookError7,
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
				Slot:     chunk.Slot,
				Sender:   chunk.Sender,
				Receiver: chunk.Receiver,
			}

			if slices.Contains(senderRoles, chunk.Sender) {
				trigger.StreamHash = chunk.HashSoFar
			}

			subscription := subscriber.Subscribe(ctx, trigger, 0*time.Millisecond)
			defer subscription.Reject()

			receivedChunk, err := subscription.Recv(ctx)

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

			if err := subscription.Accept(ctx); err != nil {
				return nil, err
			}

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

					if !trigger.Check(chunk) || chunk.PreviousHash != currentHashes[trigger.Slot] {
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
		id   types.ConversationID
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
