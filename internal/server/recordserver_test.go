package server

import (
	"context"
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

	chunkSize := 8

	recordClient := client.NewRecordClient(addr, &http.Client{})
	sessionID, err := recordClient.StartSession(
		context.Background(),
		client.RecordSessionConfig{
			PlaybookName: "test-session.db",
			ChunkSize:    chunkSize,
		},
	)
	if err != nil {
		t.Fatalf("recordClient.StartSession(): %v", err)
	}

	defer func() { _ = recordClient.CancelSession(context.Background(), sessionID) }()

	agent := loopback.NewLoopbackRecordAgent(recordClient, sessionID)
	defer agent.Close()

	ctx := context.Background()

	for _, chunk := range testPlaybook {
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
	dbPath := filepath.Join(tmpDir, "test-session.db")
	db, err := database.OpenChunkDatabase(context.Background(), dbPath, chunkSize, false)
	if err != nil {
		t.Fatalf("OpenChunkDatabase(): %v", err)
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

		if chunkCount > len(testPlaybook) {
			t.Fatalf("store more chunks (%d) than recorded (%d)", chunkCount, len(testPlaybook))
		}

		expectedChunk := testPlaybook[chunkCount-1]

		if !storedChunk.Chunk.Equal(expectedChunk) {
			t.Fatalf("Stored chunk %d doesn't match the expected", storedChunk.Chunk.SequenceNumber)
		}
	}
}
