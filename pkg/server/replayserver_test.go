package server

import (
	"context"
	"fmt"
	"io"
	"math/rand/v2"
	"net/http"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/ivknv/netpb/internal/replaytester"
	"github.com/ivknv/netpb/internal/testplaybooks"
	"github.com/ivknv/netpb/internal/testplaybooks/playbookgenerator"
	replayclient "github.com/ivknv/netpb/pkg/client/replay"
	httpreplayclient "github.com/ivknv/netpb/pkg/client/replay/http"
	"github.com/ivknv/netpb/pkg/common"
	"github.com/ivknv/netpb/pkg/playbookstore"
	"github.com/ivknv/netpb/pkg/playbookstore/sqlite"
	replay "github.com/ivknv/netpb/pkg/replay"
	"github.com/ivknv/netpb/pkg/types"
)

func TestReplayServer(t *testing.T) {
	t.Parallel()

	tmpDir := t.TempDir()
	playbooks := sqlite.NewSQLitePlaybookStore(tmpDir, false)
	transport := setupTestServer(t, playbooks, tmpDir)

	t.Run("handmade_playbooks", func(t *testing.T) {
		t.Parallel()

		tests := []struct {
			name       string
			playbook   []types.Chunk
			agentRoles []types.PeerName
		}{
			{"Server mode 1", testplaybooks.TestPlaybook1, []types.PeerName{"client"}},
			{"Client mode 1", testplaybooks.TestPlaybook1, []types.PeerName{"server"}},
			{"Server mode 2", testplaybooks.TestPlaybook2, []types.PeerName{"client"}},
			{"Client mode 2", testplaybooks.TestPlaybook2, []types.PeerName{"server"}},
			{"Server mode 3", testplaybooks.TestPlaybook3, []types.PeerName{"client"}},
			{"Client mode 3", testplaybooks.TestPlaybook3, []types.PeerName{"server"}},
			{"Server mode 4", testplaybooks.CloseSlotTestPlaybook, []types.PeerName{"S"}},
			{"Client mode 4", testplaybooks.CloseSlotTestPlaybook, []types.PeerName{"R"}},
			{"Server mode 5", testplaybooks.BasicConversationSwitchTestPlaybook, []types.PeerName{"S"}},
			{"Client mode 5", testplaybooks.BasicConversationSwitchTestPlaybook, []types.PeerName{"R"}},
			{"Server mode 6", testplaybooks.TestPlaybookError1, []types.PeerName{"peer1"}},
			{"Client mode 6", testplaybooks.TestPlaybookError1, []types.PeerName{"peer2"}},
			{"Server mode 7", testplaybooks.TestPlaybookError2, []types.PeerName{"peer1"}},
			{"Client mode 7", testplaybooks.TestPlaybookError2, []types.PeerName{"peer2"}},
			{"Server mode 8", testplaybooks.TestPlaybookError3, []types.PeerName{"peer1"}},
			{"Client mode 8", testplaybooks.TestPlaybookError3, []types.PeerName{"peer2"}},
			{"Server mode 9", testplaybooks.TestPlaybookError4, []types.PeerName{"peer1"}},
			{"Client mode 9", testplaybooks.TestPlaybookError4, []types.PeerName{"peer2"}},
			{"Server mode 10", testplaybooks.TestPlaybookError5, []types.PeerName{"peer1"}},
			{"Client mode 10", testplaybooks.TestPlaybookError5, []types.PeerName{"peer2"}},
			{"Server mode 11", testplaybooks.TestPlaybookError6, []types.PeerName{"peer1"}},
			{"Client mode 11", testplaybooks.TestPlaybookError6, []types.PeerName{"peer2"}},
			{"Server mode 12", testplaybooks.TestPlaybook4, []types.PeerName{"client"}},
			{"Client mode 12", testplaybooks.TestPlaybook4, []types.PeerName{"server"}},
			{"Server mode 13", testplaybooks.MultiSlotTestPlaybook, []types.PeerName{"client"}},
			{"Client mode 13", testplaybooks.MultiSlotTestPlaybook, []types.PeerName{"server"}},
			{"Server mode 14", testplaybooks.TestPlaybookError7, []types.PeerName{"peer1/1"}},
			{"Client mode 14", testplaybooks.TestPlaybookError7, []types.PeerName{"peer1/2"}},
			{"Multi-peer", testplaybooks.TestMultiPeerPlaybook, []types.PeerName{"peer1", "peer3"}},
		}

		for i, test := range tests {
			t.Run(test.name, func(t *testing.T) {
				t.Parallel()

				config := replayConfig{
					transport:     &transport,
					playbookStore: playbooks,
					sessionKey:    types.ReplaySessionKey(fmt.Sprintf("test-session-%d", i)),
					playbook:      test.playbook,
					agentRoles:    test.agentRoles,
					playbookName:  types.PlaybookName(fmt.Sprintf("test-session-%d.db", i)),
					queryDelay:    0 * time.Millisecond,
				}

				runReplay(config, t)
			})
		}
	})

	t.Run("generated_half_duplex", func(t *testing.T) {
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

		seedCount := 100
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
							agentRoles := make([]types.PeerName, spec.PeerCount/2)
							for j := range agentRoles {
								agentRoles[j] = types.PeerName(fmt.Sprintf("peer%d", 2*j+1))
							}

							sessionName := fmt.Sprintf("generated-half-duplex-test-session-%d-%d_%d", i, seed[0], seed[1])

							config := replayConfig{
								transport:     &transport,
								playbookStore: playbooks,
								sessionKey:    types.ReplaySessionKey(sessionName),
								playbook:      playbook,
								agentRoles:    agentRoles,
								playbookName:  types.PlaybookName(fmt.Sprintf("%s.db", sessionName)),
								queryDelay:    100 * time.Millisecond,
							}

							runReplay(config, t)
						})
					}
				})

				batchIndex++
			}
		}
	})

	t.Run("generated_full_duplex", func(t *testing.T) {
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

		seedCount := 100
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
							agentRoles := []types.PeerName{}
							for i := range spec.PeerCount {
								agentRoles = append(agentRoles, types.PeerName(fmt.Sprintf("peer%d/1", i+1)))
							}

							sessionName := fmt.Sprintf("generated-full-duplex-test-session-%d-%d_%d", i, seed[0], seed[1])

							config := replayConfig{
								transport:     &transport,
								playbookStore: playbooks,
								sessionKey:    types.ReplaySessionKey(sessionName),
								playbook:      playbook,
								agentRoles:    agentRoles,
								playbookName:  types.PlaybookName(fmt.Sprintf("%s.db", sessionName)),
								queryDelay:    100 * time.Millisecond,
							}

							runReplay(config, t)
						})
					}
				})

				batchIndex++
			}
		}
	})
}

type replayConfig struct {
	transport     *http.Transport
	sessionKey    types.ReplaySessionKey
	playbook      []types.Chunk
	agentRoles    []types.PeerName
	playbookStore playbookstore.PlaybookStore
	playbookName  types.PlaybookName
	queryDelay    time.Duration
}

func runReplay(config replayConfig, t *testing.T) {
	chunkSize := getMaxPlaybookChunkSize(config.playbook)

	output, err := config.playbookStore.OpenForRecording(
		context.Background(),
		config.playbookName,
		chunkSize,
	)
	if err != nil {
		t.Fatalf("playbookStore.OpenForRecording: %v", err)
	}

	defer func() { _ = output.Close() }()

	for _, chunk := range config.playbook {
		if err := output.WriteChunk(context.Background(), chunk); err != nil {
			t.Fatalf("output.WriteChunk: %v", err)
		}
	}

	if err := output.Save(); err != nil {
		t.Fatalf("output.Save: %v", err)
	}

	httpClient := http.Client{Transport: config.transport}
	replayClient := httpreplayclient.NewHTTPReplayClient("http://localhost", &httpClient)
	err = replayClient.StartSession(
		context.Background(),
		config.sessionKey,
		config.playbookName,
		replay.ReplaySessionConfig{
			StallTimeout: time.Second * 5,
			QueryDelay:   config.queryDelay,
		},
	)
	if err != nil {
		t.Fatalf("replayClient.StartSession: %v", err)
	}

	defer func() { _ = replayClient.DeleteSession(context.Background(), config.sessionKey) }()

	setupFunc := func(
		ctx context.Context,
		peer1 types.PeerName,
		peer2 types.PeerName,
	) (*replaytester.SetupResult, error) {
		var agentRole types.AgentRole
		var serverRole types.ServerRole

		if slices.Contains(config.agentRoles, peer1) {
			agentRole = types.AgentRole(peer1)
			serverRole = types.ServerRole(peer2)
		} else {
			agentRole = types.AgentRole(peer2)
			serverRole = types.ServerRole(peer1)
		}

		replayID, err := replayClient.ReplayConversation(
			ctx,
			config.sessionKey,
			agentRole,
			serverRole,
		)
		if err != nil {
			return nil, err
		}

		mutex := sync.Mutex{}

		type handlerState struct {
			reader replayclient.MessageReplayReaderClient
			writer replayclient.MessageReplayWriterClient
			hash   string
		}

		states := map[types.Slot]*handlerState{}

		handler := func(ctx context.Context, chunk *types.Chunk) (*replaytester.HandlerResult, error) {
			var state *handlerState
			func() {
				mutex.Lock()
				defer mutex.Unlock()

				state = states[chunk.Slot]
				if state == nil {
					state = &handlerState{}
					states[chunk.Slot] = state
				}
			}()

			var endOfMessage bool
			var endOfStream bool
			var endOfConversation bool

			if types.AgentRole(chunk.Sender) == agentRole {
				if state.writer == nil {
					writer, err := replayClient.WriteMessage(
						ctx,
						config.sessionKey,
						replayID,
						chunk.Slot,
						replayclient.WriteMessageParams{
							EndOfStream:       chunk.EndOfStream,
							EndOfConversation: chunk.EndOfConversation,
						},
					)
					if err != nil {
						return nil, err
					}

					state.writer = writer
				}

				if _, err := state.writer.Write([]byte(chunk.Data)); err != nil {
					return nil, err
				}

				if chunk.EndOfMessage {
					if err := state.writer.Close(); err != nil {
						return nil, err
					}

					endOfMessage = true
					state.writer = nil
				}

				endOfStream = chunk.EndOfStream
				endOfConversation = chunk.EndOfConversation

				state.hash = chunk.Hash
			} else {
				if state.reader == nil {
					reader, err := replayClient.ReadMessage(
						ctx,
						config.sessionKey,
						replayID,
						chunk.Slot,
						nil,
					)
					if err != nil {
						return nil, err
					}

					state.reader = reader
				}

				buf := make([]byte, chunkSize)
				offset := 0

				for offset < len(buf) {
					n, err := state.reader.Read(buf[offset:])
					offset += n

					if err != nil && err != io.EOF {
						return nil, err
					}

					if err == io.EOF {
						break
					}
				}

				endOfStream = state.reader.EndOfStream()
				endOfConversation = state.reader.EndOfConversation()

				err := state.reader.CheckEOF()
				if err == io.EOF {
					endOfMessage = true

					if err := state.reader.Close(); err != nil {
						return nil, err
					}

					state.reader = nil
				} else if err != nil {
					return nil, err
				}

				state.hash = common.ComputeChunkHash(
					state.hash,
					common.HashableChunk{
						Slot:              chunk.Slot,
						Sender:            chunk.Sender,
						Receiver:          chunk.Receiver,
						Data:              string(buf[:offset]),
						EndOfMessage:      endOfMessage,
						EndOfStream:       endOfStream,
						EndOfConversation: endOfConversation,
					},
				)
			}

			return &replaytester.HandlerResult{
				EndOfMessage: endOfMessage,
				EndOfStream:  endOfStream,
				Hash:         state.hash,
			}, nil
		}

		return &replaytester.SetupResult{ReplayID: replayID, Handler: handler}, nil
	}

	err = replaytester.RunReplayTest(context.Background(), setupFunc, config.playbook)
	if err != nil {
		t.Fatalf("RunReplayTest: %v", err)
	}

	err = replayClient.EndSession(context.Background(), config.sessionKey)
	if err != nil {
		t.Fatalf("replayClient.EndSession: %v", err)
	}
}
