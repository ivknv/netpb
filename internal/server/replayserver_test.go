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
)

func TestReplayServer(t *testing.T) {
	tmpDir := t.TempDir()

	addr := setupTestServer(t, tmpDir)

	tests := []struct {
		name         string
		playbookName string
		agentRoles   []string
	}{
		{name: "Server mode", playbookName: "test-session-1.db", agentRoles: []string{"client"}},
		{name: "Client mode", playbookName: "test-session-2.db", agentRoles: []string{"server"}},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			dsn := fmt.Sprintf("file:%s?mode=rwc", url.QueryEscape(path.Join(tmpDir, test.playbookName)))
			chunkSize := 8
			err := createSessionDB(dsn, chunkSize, testPlaybook)
			if err != nil {
				t.Fatalf("createSessionDB: %v", err)
			}

			replayClient := client.NewReplayClient(addr, &http.Client{})
			sessionID, err := replayClient.StartSession(
				context.Background(),
				client.ReplaySessionConfig{
					PlaybookName: test.playbookName,
					StallTimeout: time.Second * 5,
				},
			)
			if err != nil {
				t.Fatalf("replayClient.StartSession: %v", err)
			}

			defer func() { _ = replayClient.CancelSession(context.Background(), sessionID) }()

			agent := loopback.NewLoopbackReplayAgent(replayClient, sessionID, test.agentRoles)
			defer agent.Close()

			for _, chunk := range testPlaybook {
				err := agent.Step(context.Background(), chunk)
				if err != nil {
					t.Fatalf("agent.Step: %v", err)
				}
			}

			err = replayClient.EndSession(context.Background(), sessionID)
			if err != nil {
				t.Fatalf("replayClient.EndSession: %v", err)
			}
		})
	}
}
