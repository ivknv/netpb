package server

import (
	"context"
	"net/http"
	"path/filepath"
	"testing"

	"github.com/ivknv/netpb/pkg/database"
	"github.com/ivknv/netpb/pkg/clients/base"
	"github.com/ivknv/netpb/pkg/clients/loopback"
)

func setupRecordClient(t *testing.T, addr string, config base.RecordClientConfig) (*loopback.LoopbackRecordClient, error) {
	t.Helper()

	client := http.Client{}

	return loopback.StartLoopbackRecord(context.Background(), addr, &client, config)
}

func TestRecordServer(t *testing.T) {
	tmpDir := t.TempDir()
	addr := setupTestServer(t, tmpDir)

	chunkSize := 8

	client, err := setupRecordClient(t, addr, base.RecordClientConfig{
		SessionName: "test-session.db",
		ChunkSize:   chunkSize,
	})
	if err != nil {
		t.Fatalf("Start(): %v", err)
	}

	t.Cleanup(func() {
		_ = client.Cancel(context.Background())
		_ = client.Close()
	})

	ctx := context.Background()

	for _, chunk := range testPlaybook {
		err := client.Step(ctx, chunk)
		if err != nil {
			t.Fatalf("client.Step(): %v", err)
		}
	}

	err = client.Save(ctx)
	if err != nil {
		t.Fatalf("client.Save(): %v", err)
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

		expectedChunk := testPlaybook[chunkCount - 1]

		if !storedChunk.Chunk.Equal(expectedChunk) {
			t.Fatalf("Stored chunk %d doesn't match the expected", storedChunk.Chunk.SequenceNumber)
		}
	}
}
