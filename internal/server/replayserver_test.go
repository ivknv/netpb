package server

import (
	"context"
	"fmt"
	"net/http"
	"net/url"
	"path"
	"testing"
	"time"

	"github.com/ivknv/netpb/pkg/agents/loopback"
	"github.com/ivknv/netpb/pkg/client"
	"github.com/ivknv/netpb/pkg/database"
	"github.com/ivknv/netpb/pkg/types"
)

func TestReplayServer(t *testing.T) {
	tmpDir := t.TempDir()

	addr := setupTestServer(t, tmpDir)

	tests := []struct {
		name          string
		playbook      []database.Chunk
		inputPlaybook []database.Chunk
		agentRoles    []types.PeerName
		chunkSize     int
	}{
		{"Server mode 1", testPlaybook1, testPlaybook1, []types.PeerName{"client"}, 8},
		{"Client mode 1", testPlaybook1, testPlaybook1, []types.PeerName{"server"}, 8},
		{"Server mode 2 (stream switching triggered by send)", testPlaybook2, testPlaybook3, []types.PeerName{"client"}, 8},
		{"Client mode 2", testPlaybook2, testPlaybook2, []types.PeerName{"server"}, 8},
		{"Server mode 3 (stream switching triggered by send)", testPlaybook4, testPlaybook4, []types.PeerName{"client"}, 8},
		{"Client mode 3", testPlaybook4, testPlaybook4, []types.PeerName{"server"}, 8},
		{"Server mode 4 (stream switching triggered by recv)", testPlaybook5, testPlaybook5, []types.PeerName{"client"}, 8},
	}

	for i, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			playbookName := fmt.Sprintf("test-session-%d.db", i)

			dsn := fmt.Sprintf(
				"file:%s?mode=rwc",
				url.QueryEscape(path.Join(tmpDir, playbookName)),
			)

			if err := createSessionDB(dsn, test.chunkSize, test.playbook); err != nil {
				t.Fatalf("createSessionDB: %v", err)
			}

			replayClient := client.NewReplayClient(addr, &http.Client{})
			sessionID, err := replayClient.StartSession(
				context.Background(),
				client.ReplaySessionConfig{
					PlaybookName: playbookName,
					StallTimeout: time.Second * 5,
				},
			)
			if err != nil {
				t.Fatalf("replayClient.StartSession: %v", err)
			}

			defer func() { _ = replayClient.CancelSession(context.Background(), sessionID) }()

			agent := loopback.NewLoopbackReplayAgent(
				replayClient,
				sessionID,
				test.chunkSize,
				test.agentRoles,
			)
			defer agent.Close()

			err = agent.Run(context.Background(), test.inputPlaybook)
			if err != nil {
				t.Fatalf("agent.Run: %v", err)
			}

			err = replayClient.EndSession(context.Background(), sessionID)
			if err != nil {
				t.Fatalf("replayClient.EndSession: %v", err)
			}
		})
	}
}
