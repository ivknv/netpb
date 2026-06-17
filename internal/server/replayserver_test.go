package server

import (
	"context"
	"fmt"
	"net/url"
	"path"
	"testing"
	"time"

	"github.com/ivknv/netpb/pkg/clients/loopback"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/local"
)

func TestReplay(t *testing.T) {
	tmpDir := t.TempDir()

	addr := setupTestServer(t, tmpDir)
	conn, err := grpc.NewClient(addr, grpc.WithTransportCredentials(local.NewCredentials()))
	if err != nil {
		t.Fatalf("grpc.NewClient(): %v", err)
	}

	t.Cleanup(func() {
		_ = conn.Close()
	})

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
				conn,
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
				client.Cancel(context.Background())
				client.Close()
			})

			for _, chunk := range testPlaybook {
				t.Logf("seqnum: %d, convid: %d, final: %v", chunk.SequenceNumber, chunk.ConversationID, chunk.Final)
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
