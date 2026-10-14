package server

import (
	"context"
	"fmt"
	"net/http"
	"path/filepath"
	"testing"

	"github.com/ivknv/netpb/internal/replay/testplaybooks"
	"github.com/ivknv/netpb/pkg/client/record"
	httprecord "github.com/ivknv/netpb/pkg/client/record/http"
	"github.com/ivknv/netpb/pkg/database"
	"github.com/ivknv/netpb/pkg/types"
)

func TestRecordServer(t *testing.T) {
	t.Parallel()

	tmpDir := t.TempDir()
	transport := setupTestServer(t, tmpDir)
	httpClient := http.Client{Transport: &transport}
	addr := "http://localhost"

	for i, playbook := range testplaybooks.AllPlaybooks {
		chunkSize := getMaxPlaybookChunkSize(playbook)

		t.Run(fmt.Sprintf("Playbook_%d", i+1), func(t *testing.T) {
			t.Parallel()

			dbName := fmt.Sprintf("test-session-%d.db", i)
			recordClient := httprecord.NewHTTPRecordClient(addr, &httpClient)
			sessionKey := types.RecordSessionKey(fmt.Sprintf("test-%d", i))

			err := recordClient.StartSession(
				context.Background(),
				sessionKey,
				record.RecordSessionConfig{
					PlaybookName: dbName,
					ChunkSize:    chunkSize,
				},
			)
			if err != nil {
				t.Fatalf("recordClient.StartSession(): %v", err)
			}

			defer func() { _ = recordClient.CancelSession(context.Background(), sessionKey) }()

			ctx := context.Background()
			runRecordTest(t, ctx, playbook, recordClient, sessionKey)

			// Now check the database contents
			dbPath := filepath.Join(tmpDir, dbName)
			db, err := database.OpenPlaybook(context.Background(), dbPath, chunkSize, false, false)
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

			for storedChunk, err := range ch {
				if err != nil {
					t.Fatalf("GetAllChunks(): %v", err)
				}

				chunkCount++

				if chunkCount > len(playbook) {
					t.Fatalf("stored more chunks (%d) than recorded (%d)", chunkCount, len(playbook))
				}

				expectedChunk := playbook[chunkCount-1]

				if *storedChunk != expectedChunk {
					t.Fatalf("stored chunk %d doesn't match the expected\nexpected:%+v\ngot:%+v", storedChunk.SequenceNumber, expectedChunk, storedChunk)
				}
			}
		})
	}
}

func runRecordTest(
	t *testing.T,
	ctx context.Context,
	playbook []types.Chunk,
	recordClient record.RecordClient,
	sessionKey types.RecordSessionKey,
) {
	type streamKey struct {
		conversationID types.ConversationID
		slot           types.Slot
	}

	msgClients := map[streamKey]record.MessageRecorderClient{}
	activeConversations := map[types.ConversationID]struct{}{}

	for _, chunk := range playbook {
		k := streamKey{
			conversationID: chunk.ConversationID,
			slot:           chunk.Slot,
		}

		if _, ok := activeConversations[k.conversationID]; !ok {
			conversationID, err := recordClient.StartNewConversation(ctx, sessionKey)
			if err != nil {
				t.Fatalf("recordClient.StartNewConversation: %v", err)
			}

			activeConversations[conversationID] = struct{}{}
		}

		msgClient, ok := msgClients[k]
		if !ok {
			msgClient = recordClient.RecordMessage(
				ctx,
				sessionKey,
				k.conversationID,
				k.slot,
				record.RecordMessageParams{
					Sender:            chunk.Sender,
					Receiver:          chunk.Receiver,
					EndOfStream:       chunk.EndOfStream,
					EndOfConversation: chunk.EndOfConversation,
				},
			)
			msgClients[k] = msgClient
		}

		n, err := msgClient.Write([]byte(chunk.Data))
		if err != nil {
			t.Fatalf("msgClient.Write, chunk=%+v: %v", chunk, err)
		}
		if n != len(chunk.Data) {
			t.Fatalf("unexpected n for msgClient.Write, chunk=%+v: got %v, expected %v", chunk, n, len(chunk.Data))
		}

		if chunk.EndOfMessage {
			if err := msgClient.Close(); err != nil {
				t.Fatalf("msgClient.Close, chunk=%+v: %v", chunk, err)
			}

			delete(msgClients, k)

			if chunk.EndOfConversation {
				delete(activeConversations, k.conversationID)
			}
		}
	}

	if err := recordClient.SavePlaybook(ctx, sessionKey); err != nil {
		t.Fatalf("recordClient.SavePlaybook: %v", err)
	}
}
