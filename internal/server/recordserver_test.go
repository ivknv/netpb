package server

import (
	"context"
	"fmt"
	"net/http"
	"path/filepath"
	"testing"

	"github.com/ivknv/netpb/pkg/agents/loopback"
	"github.com/ivknv/netpb/pkg/client"
	"github.com/ivknv/netpb/pkg/database"
)

func TestRecordServer(t *testing.T) {
	tmpDir := t.TempDir()
	addr := setupTestServer(t, tmpDir)

	tests := []struct {
		name string
		playbook []database.Chunk
		chunkSize int
	}{
		{"Playbook 1", testPlaybook1, 8},
		{"Playbook 2", testPlaybook2, 8},
		{"Playbook 4", testPlaybook4, 8},
	}

	for i, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			dbName := fmt.Sprintf("test-session-%d.db", i)
			recordClient := client.NewRecordClient(addr, &http.Client{})
			sessionID, err := recordClient.StartSession(
				context.Background(),
				client.RecordSessionConfig{
					PlaybookName: dbName,
					ChunkSize:    test.chunkSize,
				},
			)
			if err != nil {
				t.Fatalf("recordClient.StartSession(): %v", err)
			}

			defer func() { _ = recordClient.CancelSession(context.Background(), sessionID) }()

			agent := loopback.NewLoopbackRecordAgent(recordClient, sessionID)
			defer agent.Close()

			ctx := context.Background()

			for _, chunk := range test.playbook {
				err := agent.Step(ctx, chunk)
				if err != nil {
					t.Fatalf("agent.Step(): %v", err)
				}
			}

			err = recordClient.SavePlaybook(ctx, sessionID)
			if err != nil {
				t.Fatalf("recordClient.SavePlaybook(): %v", err)
			}

			// Now check the database contents
			dbPath := filepath.Join(tmpDir, dbName)
			db, err := database.OpenPlaybook(context.Background(), dbPath, test.chunkSize, false)
			if err != nil {
				t.Fatalf("OpenPlaybook(): %v", err)
			}
			defer func() { _ = db.Close() }()

			tx, err := db.Begin()
			if err != nil {
				t.Fatalf("db.Begin(): %v", err)
			}
			defer func() { _ = tx.Rollback() }()

			ch := tx.GetAllChunks(context.Background())
			chunkCount := 0

			for storedChunk := range ch {
				if storedChunk.Err != nil {
					t.Fatalf("GetAllChunks(): %v", storedChunk.Err)
				}

				chunkCount++

				if chunkCount > len(test.playbook) {
					t.Fatalf("store more chunks (%d) than recorded (%d)", chunkCount, len(test.playbook))
				}

				expectedChunk := test.playbook[chunkCount-1]

				if !storedChunk.Chunk.Equal(expectedChunk) {
					t.Fatalf("Stored chunk %d doesn't match the expected", storedChunk.Chunk.SequenceNumber)
				}
			}
		})
	}
}
