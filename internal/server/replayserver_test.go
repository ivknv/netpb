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
)

func TestReplayServer(t *testing.T) {
	tmpDir := t.TempDir()

	addr := setupTestServer(t, tmpDir)
	client := http.Client{}

	tests := []struct {
		name string
		sessionName string
		agentRoles []string
	}{
		{name: "Server mode", sessionName: "test-session-1.db", agentRoles: []string{"client"}},
		{name: "Client mode", sessionName: "test-session-2.db", agentRoles: []string{"server"}},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			dsn := fmt.Sprintf("file:%s?mode=rwc", url.QueryEscape(path.Join(tmpDir, test.sessionName)))
			err := createSessionDB(dsn, 8, testPlaybook)
			if err != nil {
				t.Fatalf("createSessionDB: %v", err)
			}

			agent, err := loopback.StartLoopbackReplay(
				context.Background(),
				addr,
				&client,
				loopback.LoopbackReplayAgentConfig{
					SessionName: test.sessionName,
					StallTimeout: time.Second * 5,
					Roles: test.agentRoles,
				},
			)

			if err != nil {
				t.Fatalf("StartLoopbackReplay: %v", err)
			}

			t.Cleanup(func() {
				_ = agent.Cancel(context.Background())
				_ = agent.Close()
			})

			for _, chunk := range testPlaybook {
				err := agent.Step(context.Background(), chunk)
				if err != nil {
					t.Fatalf("Step: %v", err)
				}
			}

			err = agent.End(context.Background())
			if err != nil {
				t.Fatalf("End: %v", err)
			}
		})
	}
}
