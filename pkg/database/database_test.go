// database_test.go
package database

import (
	"context"
	"errors"
	"testing"
)

func mustOpenDB(t *testing.T) (*ChunkDatabase, *ChunkDatabaseTx) {
	t.Helper()

	testChunkSize := 4
	db, err := OpenChunkDatabase(context.Background(), "file::memory:?cache=shared", testChunkSize, true)
	if err != nil {
		t.Fatalf("OpenChunkDatabase(): %v", err)
	}

	tx, err := db.Begin()
	if err != nil {
		t.Fatalf("ChunkDatabase.Begin(): %v", err)
	}

	t.Cleanup(func() {
		err := tx.Commit()
		if err != nil {
			t.Errorf("ChunkDatabase.Close(): %v", err)
		}

		err = db.Close()
		if err != nil {
			t.Fatalf("ChunkDatabase.Close(): %v", err)
		}
	})

	return db, tx
}

func TestChunkDatabase(t *testing.T) {
	t.Run("Add and then get chunk", func(t *testing.T) {
		_, tx := mustOpenDB(t)
		expectedChunk := Chunk{
			SequenceNumber:      1,
			ConversationID:      1,
			FlowID:              1,
			ChunkNumber:         0,
			Sender:              "client",
			Receiver:            "server",
			Data:                []byte("1234"),
			HashSoFar:           "00000000000000000000000000000000",
			Final:               true,
			StartOfConversation: true,
			EndOfConversation:   false,
		}

		err := tx.AddChunk(context.Background(), expectedChunk)
		if err != nil {
			t.Fatal(err)
		}

		chunk, err := tx.GetChunk(context.Background(), 1)
		if err != nil {
			t.Fatal(err)
		}

		if chunk == nil {
			t.Fatal("Chunk was not found")
		}

		if !chunk.Equal(expectedChunk) {
			t.Error("Retrieved chunk is not the same as added")
		}

		chunkCount, err := tx.GetChunkCount(context.Background())
		if err != nil {
			t.Errorf("ChunkDatabase.GetChunkCount(): %v", err)
		}

		if chunkCount != 1 {
			t.Errorf("Unexpected chunk count: %d", chunkCount)
		}
	})

	t.Run("Get non-existent chunk", func(t *testing.T) {
		_, tx := mustOpenDB(t)
		chunk, err := tx.GetChunk(context.Background(), 123)
		if err != nil {
			t.Fatal(err)
		}
		if chunk != nil {
			t.Error("Chunk with sequence number 123 should not exist")
		}
	})

	t.Run("End conversation", func(t *testing.T) {
		_, tx := mustOpenDB(t)
		chunks := []Chunk{
			{
				SequenceNumber:      1,
				ConversationID:      1,
				FlowID:              1,
				ChunkNumber:         0,
				Sender:              "client",
				Receiver:            "server",
				Data:                []byte("1234"),
				HashSoFar:           "00000000000000000000000000000000",
				Final:               true,
				StartOfConversation: true,
				EndOfConversation:   false,
			},
			{
				SequenceNumber:      2,
				ConversationID:      1,
				FlowID:              2,
				ChunkNumber:         0,
				Sender:              "server",
				Receiver:            "client",
				Data:                []byte("5678"),
				HashSoFar:           "00000000000000000000000000000001",
				Final:               true,
				StartOfConversation: false,
				EndOfConversation:   false,
			},
			{
				SequenceNumber:      3,
				ConversationID:      2,
				FlowID:              3,
				ChunkNumber:         0,
				Sender:              "client",
				Receiver:            "server",
				Data:                []byte("1234"),
				HashSoFar:           "00000000000000000000000000000000",
				Final:               true,
				StartOfConversation: true,
				EndOfConversation:   false,
			},
			{
				SequenceNumber:      4,
				ConversationID:      2,
				FlowID:              4,
				ChunkNumber:         0,
				Sender:              "server",
				Receiver:            "client",
				Data:                []byte("5678"),
				HashSoFar:           "00000000000000000000000000000001",
				Final:               true,
				StartOfConversation: false,
				EndOfConversation:   false,
			},
		}

		for _, chunk := range chunks {
			err := tx.AddChunk(context.Background(), chunk)
			if err != nil {
				t.Fatalf("tx.AddChunk(): %v", err)
			}
		}

		err := tx.EndConversation(context.Background(), 2)
		if err != nil {
			t.Fatalf("tx.EndConversation(): %v", err)
		}

		chunk, err := tx.GetChunk(context.Background(), 4)
		if err != nil {
			t.Fatalf("tx.GetChunk(): %v", err)
		}

		if !chunk.EndOfConversation {
			t.Fatalf("EndOfConversation was not set")
		}

		for seqnum := int64(1); seqnum < 4; seqnum++ {
			chunk, err := tx.GetChunk(context.Background(), seqnum)
			if err != nil {
				t.Fatalf("tx.GetChunk(): %v", err)
			}

			if chunk.EndOfConversation {
				t.Fatalf("EndOfConversation was unexpectedly set")
			}
		}
	})

	t.Run("Identify flow", func(t *testing.T) {
		_, tx := mustOpenDB(t)

		chunks := []Chunk{
			{
				SequenceNumber:      1,
				ConversationID:      1,
				FlowID:              1,
				ChunkNumber:         0,
				Sender:              "client",
				Receiver:            "server",
				Data:                []byte("1234"),
				HashSoFar:           "00000000000000000000000000000000",
				Final:               false,
				StartOfConversation: true,
				EndOfConversation:   false,
			},
			{
				SequenceNumber:      2,
				ConversationID:      1,
				FlowID:              1,
				ChunkNumber:         1,
				Sender:              "client",
				Receiver:            "server",
				Data:                []byte("5678"),
				HashSoFar:           "00000000000000000000000000000001",
				Final:               true,
				StartOfConversation: true,
				EndOfConversation:   false,
			},
			{
				SequenceNumber:      3,
				ConversationID:      2,
				FlowID:              2,
				ChunkNumber:         0,
				Sender:              "client",
				Receiver:            "server",
				Data:                []byte("1234"),
				HashSoFar:           "00000000000000000000000000000000",
				Final:               false,
				StartOfConversation: true,
				EndOfConversation:   false,
				Label:               "my-label",
				Info:                "my-info",
			},
			{
				SequenceNumber:      4,
				ConversationID:      1,
				FlowID:              3,
				ChunkNumber:         0,
				Sender:              "server",
				Receiver:            "client",
				Data:                []byte("resp"),
				HashSoFar:           "00000000000000000000000000000004",
				Final:               true,
				StartOfConversation: false,
				EndOfConversation:   true,
			},
			{
				SequenceNumber:      5,
				ConversationID:      2,
				FlowID:              2,
				ChunkNumber:         1,
				Sender:              "client",
				Receiver:            "server",
				Data:                []byte("6789"),
				HashSoFar:           "00000000000000000000000000000002",
				Final:               true,
				StartOfConversation: true,
				EndOfConversation:   false,
				Label:               "my-label",
				Info:                "my-info",
			},
			{
				SequenceNumber:      6,
				ConversationID:      2,
				FlowID:              4,
				ChunkNumber:         0,
				Sender:              "server",
				Receiver:            "client",
				Data:                []byte("9876"),
				HashSoFar:           "00000000000000000000000000000005",
				Final:               true,
				StartOfConversation: false,
				EndOfConversation:   true,
			},
			{
				SequenceNumber:      7,
				ConversationID:      3,
				FlowID:              5,
				ChunkNumber:         0,
				Sender:              "client",
				Receiver:            "server",
				Data:                []byte("1234"),
				HashSoFar:           "00000000000000000000000000000000",
				Final:               false,
				StartOfConversation: true,
				EndOfConversation:   false,
			},
			{
				SequenceNumber:      8,
				ConversationID:      3,
				FlowID:              5,
				ChunkNumber:         1,
				Sender:              "client",
				Receiver:            "server",
				Data:                []byte("1111"),
				HashSoFar:           "00000000000000000000000000000009",
				Final:               true,
				StartOfConversation: true,
				EndOfConversation:   true,
			},
		}

		for _, chunk := range chunks {
			err := tx.AddChunk(context.Background(), chunk)
			if err != nil {
				t.Fatal(err)
			}
		}

		tests := []struct {
			name                   string
			sendSignature          *SendFlowSignature
			recvSignature          *RecvFlowSignature
			anySignature           *AnyFlowSignature
			expectedFlowID         int64
			expectedSequenceNumber int64
			expectedError          error
		}{
			{
				name: "Ambiguous flow",
				sendSignature: &SendFlowSignature{
					MinSequenceNumber: 1,
					ChunkNumber:       0,
					Sender:            "client",
					Receiver:          "server",
					HashSoFar:         "00000000000000000000000000000000",
					Final:             false,
				},
				expectedFlowID:         0,
				expectedSequenceNumber: 0,
				expectedError:          ErrAmbiguousFlow,
			},
			{
				name: "Flow 1",
				sendSignature: &SendFlowSignature{
					MinSequenceNumber: 1,
					ChunkNumber:       1,
					Sender:            "client",
					Receiver:          "server",
					HashSoFar:         "00000000000000000000000000000001",
					Final:             true,
				},
				expectedFlowID:         1,
				expectedSequenceNumber: 2,
				expectedError:          nil,
			},
			{
				name: "Flow 2",
				sendSignature: &SendFlowSignature{
					MinSequenceNumber: 1,
					ChunkNumber:       1,
					Sender:            "client",
					Receiver:          "server",
					HashSoFar:         "00000000000000000000000000000002",
					Final:             true,
					Label:             "my-label",
				},
				expectedFlowID:         2,
				expectedSequenceNumber: 5,
				expectedError:          nil,
			},
			{
				name: "Non-existent send-flow",
				sendSignature: &SendFlowSignature{
					MinSequenceNumber: 1,
					ChunkNumber:       0,
					Sender:            "client",
					Receiver:          "server",
					HashSoFar:         "99999999999999999999999999999999",
					Final:             false,
				},
				expectedFlowID:         0,
				expectedSequenceNumber: 0,
				expectedError:          nil,
			},
			{
				name: "Receive-flow 1",
				recvSignature: &RecvFlowSignature{
					MinSequenceNumber: 1,
					Sender:            "client",
					Receiver:          "server",
				},
				expectedFlowID:         1,
				expectedSequenceNumber: 1,
				expectedError:          nil,
			},
			{
				name: "Receive-flow 2",
				recvSignature: &RecvFlowSignature{
					MinSequenceNumber: 2,
					Sender:            "client",
					Receiver:          "server",
					Label:             "my-label",
				},
				expectedFlowID:         2,
				expectedSequenceNumber: 3,
				expectedError:          nil,
			},
			{
				name: "Non-existent receive-flow",
				recvSignature: &RecvFlowSignature{
					MinSequenceNumber: 1,
					Sender:            "1234",
					Receiver:          "5678",
				},
				expectedFlowID:         0,
				expectedSequenceNumber: 0,
				expectedError:          nil,
			},
			{
				name: "Match by roles (flow 1)",
				anySignature: &AnyFlowSignature{
					MinSequenceNumber: 1,
					MinConversationID: 1,
					AgentRole:         "client",
					ServerRole:        "server",
				},
				expectedFlowID:         1,
				expectedSequenceNumber: 1,
				expectedError:          nil,
			},
			{
				name: "Match by roles (flow 2)",
				anySignature: &AnyFlowSignature{
					MinSequenceNumber: 2,
					MinConversationID: 2,
					AgentRole:         "client",
					ServerRole:        "server",
					Label:             "my-label",
				},
				expectedFlowID:         2,
				expectedSequenceNumber: 3,
				expectedError:          nil,
			},
			{
				name: "Label mismatch",
				sendSignature: &SendFlowSignature{
					MinSequenceNumber: 1,
					ChunkNumber:       0,
					Sender:            "client",
					Receiver:          "server",
					HashSoFar:         "00000000000000000000000000000000",
					Final:             false,
					Label:             "nonexistent",
				},
				expectedFlowID:         0,
				expectedSequenceNumber: 0,
				expectedError:          nil,
			},
			{
				name: "Label match",
				recvSignature: &RecvFlowSignature{
					MinSequenceNumber: 2,
					Sender:            "client",
					Receiver:          "server",
					Label:             "my-label",
				},
				expectedFlowID:         2,
				expectedSequenceNumber: 3,
				expectedError:          nil,
			},
		}

		for _, test := range tests {
			t.Run(test.name, func(t *testing.T) {
				var chunk *Chunk
				var err error

				if test.sendSignature != nil {
					chunk, err = tx.MatchConversationBySendSig(context.Background(), *test.sendSignature)
				} else if test.recvSignature != nil {
					chunk, err = tx.MatchConversationByRecvSig(context.Background(), *test.recvSignature)
				} else if test.anySignature != nil {
					chunk, err = tx.MatchFlowByRoles(context.Background(), *test.anySignature)
				} else {
					t.Fatal("Broken test")
				}

				if !errors.Is(err, test.expectedError) {
					t.Errorf("Got %v instead of %v", err, test.expectedError)
				}

				var sequenceNumber int64
				var flowID int64
				if chunk != nil {
					sequenceNumber = chunk.SequenceNumber
					flowID = chunk.FlowID
				}

				if sequenceNumber != test.expectedSequenceNumber {
					t.Errorf(
						"Unexpected SequenceNumber %d instead of %d",
						sequenceNumber,
						test.expectedSequenceNumber,
					)
				}

				if flowID != test.expectedFlowID {
					t.Errorf("Unexpected FlowID %d instead of %d", flowID, test.expectedFlowID)
				}
			})
		}
	})
}

func TestMarkConversationStart(t *testing.T) {
	_, tx := mustOpenDB(t)
	chunks := []Chunk{
		{SequenceNumber: 1, ConversationID: 1, FlowID: 1, ChunkNumber: 0, Sender: "a", Receiver: "b", Data: []byte("1234"), HashSoFar: "00000000000000000000000000000000", Final: false},
		{SequenceNumber: 2, ConversationID: 1, FlowID: 1, ChunkNumber: 1, Sender: "a", Receiver: "b", Data: []byte("5678"), HashSoFar: "00000000000000000000000000000001", Final: true},
		{SequenceNumber: 3, ConversationID: 1, FlowID: 2, ChunkNumber: 0, Sender: "b", Receiver: "a", Data: []byte("90ab"), HashSoFar: "00000000000000000000000000000002", Final: true},
		{SequenceNumber: 4, ConversationID: 2, FlowID: 3, ChunkNumber: 0, Sender: "a", Receiver: "b", Data: []byte("cdef"), HashSoFar: "00000000000000000000000000000003", Final: true},
	}
	for _, c := range chunks {
		if err := tx.AddChunk(context.Background(), c); err != nil {
			t.Fatalf("AddChunk: %v", err)
		}
	}

	if err := tx.MarkConversationStart(context.Background(), 1); err != nil {
		t.Fatalf("MarkConversationStart: %v", err)
	}

	chunk, err := tx.GetChunk(context.Background(), 1)
	if err != nil {
		t.Fatalf("GetChunk: %v", err)
	}
	if !chunk.StartOfConversation {
		t.Error("expected startofconv on seqnum 1")
	}

	for _, sequenceNumber := range []int64{2} {
		chunk, err := tx.GetChunk(context.Background(), sequenceNumber)
		if err != nil {
			t.Fatalf("GetChunk(%d): %v", sequenceNumber, err)
		}
		if !chunk.StartOfConversation {
			t.Errorf("expected startofconv on seqnum %d (same flow)", sequenceNumber)
		}
	}

	chunk, err = tx.GetChunk(context.Background(), 3)
	if err != nil {
		t.Fatalf("GetChunk: %v", err)
	}
	if chunk.StartOfConversation {
		t.Error("flow 2 should not have startofconv")
	}

	chunk, err = tx.GetChunk(context.Background(), 4)
	if err != nil {
		t.Fatalf("GetChunk: %v", err)
	}
	if chunk.StartOfConversation {
		t.Error("conversation 2 should not be marked")
	}
}

func TestDeleteFlow(t *testing.T) {
	_, tx := mustOpenDB(t)
	chunks := []Chunk{
		{SequenceNumber: 1, ConversationID: 1, FlowID: 1, ChunkNumber: 0, Sender: "a", Receiver: "b", Data: []byte("1234"), HashSoFar: "00000000000000000000000000000000", Final: false},
		{SequenceNumber: 2, ConversationID: 1, FlowID: 1, ChunkNumber: 1, Sender: "a", Receiver: "b", Data: []byte("5678"), HashSoFar: "00000000000000000000000000000001", Final: true},
		{SequenceNumber: 3, ConversationID: 1, FlowID: 2, ChunkNumber: 0, Sender: "b", Receiver: "a", Data: []byte("90ab"), HashSoFar: "00000000000000000000000000000002", Final: false},
		{SequenceNumber: 4, ConversationID: 1, FlowID: 2, ChunkNumber: 0, Sender: "b", Receiver: "a", Data: []byte("90ab"), HashSoFar: "00000000000000000000000000000003", Final: true},
	}
	for _, c := range chunks {
		if err := tx.AddChunk(context.Background(), c); err != nil {
			t.Fatalf("AddChunk: %v", err)
		}
	}

	flowIDToDelete := int64(2)
	associatedConversationID := int64(1)

	if err := tx.DeleteFlow(context.Background(), associatedConversationID, flowIDToDelete); err != nil {
		t.Fatalf("DeleteFlow: %v", err)
	}

	deletedSequenceNumbers := []int64{3, 4}
	for _, sequenceNumber := range deletedSequenceNumbers {
		chunk, err := tx.GetChunk(context.Background(), sequenceNumber)
		if err != nil {
			t.Fatalf("GetChunk(%d): %v", sequenceNumber, err)
		}
		if chunk != nil {
			t.Errorf("deleted flow chunk with seqnum=%d should be gone", sequenceNumber)
		}
	}

	remainingSequenceNumbers := []int64{1, 2}
	for _, sequenceNumber := range remainingSequenceNumbers {
		chunk, err := tx.GetChunk(context.Background(), sequenceNumber)
		if err != nil {
			t.Fatalf("GetChunk: %v", err)
		}
		if chunk == nil {
			t.Errorf("Chunk with seqnum=%d should still exist", sequenceNumber)
		}
	}
}
