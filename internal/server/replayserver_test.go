package server

import (
	"context"
	"fmt"
	"net/http"
	"net/url"
	"path"
	"testing"
	"time"

	"github.com/ivknv/netpb/pkg/clients/loopback"
)

func TestReplayServer(t *testing.T) {
	tmpDir := t.TempDir()

	addr := setupTestServer(t, tmpDir)
	client := http.Client{}

	tests := []struct {
		name string
		sessionName string
		clientRoles []string
	}{
		{name: "Server mode", sessionName: "test-session-1.db", clientRoles: []string{"client"}},
		{name: "Client mode", sessionName: "test-session-2.db", clientRoles: []string{"server"}},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			dsn := fmt.Sprintf("file:%s?mode=rwc", url.QueryEscape(path.Join(tmpDir, test.sessionName)))
			err := createSessionDB(dsn, 8, testPlaybook)
			if err != nil {
				t.Fatalf("createSessionDB: %v", err)
			}

			client, err := loopback.StartLoopbackReplay(
				context.Background(),
				addr,
				&client,
				loopback.LoopbackReplayClientConfig{
					SessionName: test.sessionName,
					StallTimeout: time.Second * 5,
					Roles: test.clientRoles,
				},
			)

			if err != nil {
				t.Fatalf("StartLoopbackReplay: %v", err)
			}

			t.Cleanup(func() {
				_ = client.Cancel(context.Background())
				_ = client.Close()
			})

			for _, chunk := range testPlaybook {
				err := client.Step(context.Background(), chunk)
				if err != nil {
					t.Fatalf("Step: %v", err)
				}
			}

			err = client.End(context.Background())
			if err != nil {
				t.Fatalf("End: %v", err)
			}
		})
	}
}
