package server

import (
	"context"
	"path/filepath"
	"testing"

	"github.com/ivknv/netpb/internal/database"
	recordpb "github.com/ivknv/netpb/internal/pb/record/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/local"
)

func setupRecordClient(t *testing.T, addr string) recordpb.RecordServiceClient {
	t.Helper()

	conn, err := grpc.NewClient(addr, grpc.WithTransportCredentials(local.NewCredentials()))
	if err != nil {
		t.Fatalf("grpc.NewClient(): %v", err)
	}

	t.Cleanup(func() {
		_ = conn.Close()
	})

	return recordpb.NewRecordServiceClient(conn)
}

type flowData struct {
	sender   string
	receiver string
	start    bool
	data     string
}

type convData struct {
	flows []flowData
}

func TestRecordServerRecording(t *testing.T) {
	conversations := []convData{
		{
			flows: []flowData{
				{sender: "client", receiver: "server", start: true, data: "some example data over here\nsome more data"},
				{sender: "server", receiver: "client", start: false, data: "atad erom emos\nereh revo atad elpmaxe emos"},
			},
		},
		{
			flows: []flowData{
				{sender: "client", receiver: "server", start: true, data: "some example data, except it's different this time"},
				{sender: "server", receiver: "client", start: false, data: "emit siht tnereffid s'ti tpecxe ,atad elpmaxe emos"},
			},
		},
		{
			flows: []flowData{
				{sender: "client", receiver: "server", start: true, data: "reverse this string"},
				{sender: "server", receiver: "client", start: false, data: "gnirts siht esrever"},
			},
		},
	}

	tmpDir := t.TempDir()
	addr := setupTestServer(t, tmpDir)
	client := setupRecordClient(t, addr)

	ctx := context.Background()

	// First, we'll do a test recording
	chunkSize := int64(8)
	startResp, err := client.Start(ctx, &recordpb.StartRequest{
		SessionName: "test-session.db",
		ChunkSize:   &chunkSize,
	})
	if err != nil {
		t.Fatalf("Start(): %v", err)
	}
	sessionID := startResp.SessionId

	for _, conv := range conversations {
		convResp, err := client.NewConversation(
			ctx,
			&recordpb.NewConversationRequest{
				SessionId: sessionID,
			},
		)
		if err != nil {
			t.Fatalf("NewConversation(): %v", err)
		}
		conversationID := convResp.ConversationId

		for _, flow := range conv.flows {
			stream, err := client.RecordFlow(ctx)
			if err != nil {
				t.Fatalf("RecordFlow(): %v", err)
			}

			err = stream.Send(&recordpb.RecordFlowCommand{
				Command: &recordpb.RecordFlowCommand_Headers{
					Headers: &recordpb.FlowHeadersCommand{
						SessionId:           sessionID,
						ConversationId:      conversationID,
						StartOfConversation: flow.start,
						Sender:              flow.sender,
						Receiver:            flow.receiver,
					},
				},
			})
			if err != nil {
				t.Fatalf("RecordFlow.Send(headers): %v", err)
			}

			err = stream.Send(&recordpb.RecordFlowCommand{
				Command: &recordpb.RecordFlowCommand_Record{
					Record: &recordpb.RecordChunkCommand{
						Chunk: []byte(flow.data),
					},
				},
			})
			if err != nil {
				t.Fatalf("RecordFlow.Send(record): %v", err)
			}

			_, err = stream.CloseAndRecv()
			if err != nil {
				t.Fatalf("RecordFlow.CloseAndRecv(): %v", err)
			}
		}

		_, err = client.EndConversation(ctx, &recordpb.EndConversationRequest{
			SessionId:      sessionID,
			ConversationId: conversationID,
		})
		if err != nil {
			t.Fatalf("EndConversation(): %v", err)
		}
	}

	_, err = client.Save(ctx, &recordpb.SaveRequest{SessionId: sessionID})
	if err != nil {
		t.Fatalf("Save(): %v", err)
	}

	// Now check the database contents
	dbPath := filepath.Join(tmpDir, "test-session.db")
	db, err := database.OpenChunkDatabase(context.Background(), dbPath, int(chunkSize))
	if err != nil {
		t.Fatalf("OpenChunkDatabase(): %v", err)
	}
	defer db.Close()

	tx, err := db.Begin(context.Background())
	if err != nil {
		t.Fatalf("db.Begin(): %v", err)
	}
	defer tx.Rollback()

	ch := make(chan database.ChunkOrError)
	go tx.GetAllChunks(context.Background(), ch)

	var allChunks []database.Chunk
	for ce := range ch {
		if ce.Err != nil {
			t.Fatalf("GetAllChunks(): %v", ce.Err)
		}
		allChunks = append(allChunks, *ce.Chunk)
	}

	convChunks := make(map[int64][]database.Chunk)
	var convIDsInOrder []int64
	for _, c := range allChunks {
		if _, ok := convChunks[c.ConversationID]; !ok {
			convIDsInOrder = append(convIDsInOrder, c.ConversationID)
		}
		convChunks[c.ConversationID] = append(convChunks[c.ConversationID], c)
	}

	if len(convIDsInOrder) != len(conversations) {
		t.Fatalf("expected %d conversations, got %d", len(conversations), len(convIDsInOrder))
	}

	for ci, convID := range convIDsInOrder {
		expectedConv := conversations[ci]
		convChunk := convChunks[convID]

		flowChunks := make(map[int64][]database.Chunk)
		var flowIDsInOrder []int64
		for _, c := range convChunk {
			if _, ok := flowChunks[c.FlowID]; !ok {
				flowIDsInOrder = append(flowIDsInOrder, c.FlowID)
			}
			flowChunks[c.FlowID] = append(flowChunks[c.FlowID], c)
		}

		if len(flowIDsInOrder) != len(expectedConv.flows) {
			t.Fatalf("conversation %d: expected %d flows, got %d", ci+1, len(expectedConv.flows), len(flowIDsInOrder))
		}

		for fi, flowID := range flowIDsInOrder {
			chunks := flowChunks[flowID]
			expectedFlow := expectedConv.flows[fi]

			var data []byte
			for _, c := range chunks {
				data = append(data, c.Data...)
			}
			if string(data) != expectedFlow.data {
				t.Errorf(
					"conversation %d, flow %d (%s->%s): data mismatch",
					ci+1,
					fi+1,
					expectedFlow.sender,
					expectedFlow.receiver,
				)
			}

			if chunks[0].Sender != expectedFlow.sender {
				t.Errorf(
					"conversation %d, flow %d: sender expected %q, got %q",
					ci+1,
					fi+1,
					expectedFlow.sender,
					chunks[0].Sender,
				)
			}
			if chunks[0].Receiver != expectedFlow.receiver {
				t.Errorf(
					"conversation %d, flow %d: receiver expected %q, got %q",
					ci+1,
					fi+1,
					expectedFlow.receiver,
					chunks[0].Receiver,
				)
			}
			if chunks[0].StartOfConversation != expectedFlow.start {
				t.Errorf(
					"conversation %d, flow %d: startofconv expected %v, got %v",
					ci+1,
					fi+1,
					expectedFlow.start,
					chunks[0].StartOfConversation,
				)
			}
			if !chunks[len(chunks)-1].Final {
				t.Errorf(
					"conversation %d, flow %d: last chunk not marked final",
					ci+1,
					fi+1,
				)
			}
			if fi == len(flowIDsInOrder)-1 && !chunks[len(chunks)-1].EndOfConversation {
				t.Errorf("conversation %d: last flow not marked endofconv", ci+1)
			}
		}
	}
}
