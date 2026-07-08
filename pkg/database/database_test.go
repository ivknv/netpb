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
			SequenceNumber:    1,
			ConversationID:    1,
			MsgID:            1,
			ChunkNumber:       0,
			Sender:            "client",
			Receiver:          "server",
			Data:              []byte("1234"),
			HashSoFar:         "00000000000000000000000000000000",
			Final:             true,
			MsgNumber:        0,
			EndOfConversation: false,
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

	t.Run("Identify message", func(t *testing.T) {
		_, tx := mustOpenDB(t)

		chunks := []Chunk{
			{
				SequenceNumber:    1,
				ConversationID:    1,
				MsgID:            1,
				ChunkNumber:       0,
				Sender:            "client",
				Receiver:          "server",
				Data:              []byte("1234"),
				HashSoFar:         "00000000000000000000000000000000",
				Final:             false,
				MsgNumber:        0,
				EndOfConversation: false,
			},
			{
				SequenceNumber:    2,
				ConversationID:    1,
				MsgID:            1,
				ChunkNumber:       1,
				Sender:            "client",
				Receiver:          "server",
				Data:              []byte("5678"),
				HashSoFar:         "00000000000000000000000000000001",
				Final:             true,
				MsgNumber:        0,
				EndOfConversation: false,
			},
			{
				SequenceNumber:    3,
				ConversationID:    2,
				MsgID:            2,
				ChunkNumber:       0,
				Sender:            "client",
				Receiver:          "server",
				Data:              []byte("1234"),
				HashSoFar:         "00000000000000000000000000000000",
				Final:             false,
				MsgNumber:        0,
				EndOfConversation: false,
				Label:             "my-label",
				Info:              "my-info",
			},
			{
				SequenceNumber:    4,
				ConversationID:    1,
				MsgID:            3,
				ChunkNumber:       0,
				Sender:            "server",
				Receiver:          "client",
				Data:              []byte("resp"),
				HashSoFar:         "00000000000000000000000000000004",
				Final:             true,
				MsgNumber:        1,
				EndOfConversation: true,
			},
			{
				SequenceNumber:    5,
				ConversationID:    2,
				MsgID:            2,
				ChunkNumber:       1,
				Sender:            "client",
				Receiver:          "server",
				Data:              []byte("6789"),
				HashSoFar:         "00000000000000000000000000000002",
				Final:             true,
				MsgNumber:        0,
				EndOfConversation: false,
				Label:             "my-label",
				Info:              "my-info",
			},
			{
				SequenceNumber:    6,
				ConversationID:    2,
				MsgID:            4,
				ChunkNumber:       0,
				Sender:            "server",
				Receiver:          "client",
				Data:              []byte("9876"),
				HashSoFar:         "00000000000000000000000000000005",
				Final:             true,
				MsgNumber:        1,
				EndOfConversation: true,
			},
			{
				SequenceNumber:    7,
				ConversationID:    3,
				MsgID:            5,
				ChunkNumber:       0,
				Sender:            "client",
				Receiver:          "server",
				Data:              []byte("1234"),
				HashSoFar:         "00000000000000000000000000000000",
				Final:             false,
				MsgNumber:        0,
				EndOfConversation: false,
			},
			{
				SequenceNumber:    8,
				ConversationID:    3,
				MsgID:            5,
				ChunkNumber:       1,
				Sender:            "client",
				Receiver:          "server",
				Data:              []byte("1111"),
				HashSoFar:         "00000000000000000000000000000009",
				Final:             true,
				MsgNumber:        0,
				EndOfConversation: true,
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
			sendSignature          *OutgoingMessageSignature
			recvSignature          *IncomingMessageSignature
			anySignature           *AnyMessageSignature
			expectedMsgID         int64
			expectedSequenceNumber int64
			expectedError          error
		}{
			{
				name: "Ambiguous message",
				sendSignature: &OutgoingMessageSignature{
					MinSequenceNumber: 1,
					ChunkNumber:       0,
					Sender:            "client",
					Receiver:          "server",
					HashSoFar:         "00000000000000000000000000000000",
					Final:             false,
				},
				expectedMsgID:         0,
				expectedSequenceNumber: 0,
				expectedError:          ErrMessageIsAmbiguous,
			},
			{
				name: "Message 1",
				sendSignature: &OutgoingMessageSignature{
					MinSequenceNumber: 1,
					ChunkNumber:       1,
					Sender:            "client",
					Receiver:          "server",
					HashSoFar:         "00000000000000000000000000000001",
					Final:             true,
				},
				expectedMsgID:         1,
				expectedSequenceNumber: 2,
				expectedError:          nil,
			},
			{
				name: "Message 2",
				sendSignature: &OutgoingMessageSignature{
					MinSequenceNumber: 1,
					ChunkNumber:       1,
					Sender:            "client",
					Receiver:          "server",
					HashSoFar:         "00000000000000000000000000000002",
					Final:             true,
					Label:             "my-label",
				},
				expectedMsgID:         2,
				expectedSequenceNumber: 5,
				expectedError:          nil,
			},
			{
				name: "Non-existent outgoing message",
				sendSignature: &OutgoingMessageSignature{
					MinSequenceNumber: 1,
					ChunkNumber:       0,
					Sender:            "client",
					Receiver:          "server",
					HashSoFar:         "99999999999999999999999999999999",
					Final:             false,
				},
				expectedMsgID:         0,
				expectedSequenceNumber: 0,
				expectedError:          nil,
			},
			{
				name: "Incoming message 1",
				recvSignature: &IncomingMessageSignature{
					MinSequenceNumber: 1,
					Sender:            "client",
					Receiver:          "server",
				},
				expectedMsgID:         1,
				expectedSequenceNumber: 1,
				expectedError:          nil,
			},
			{
				name: "Incoming message 2",
				recvSignature: &IncomingMessageSignature{
					MinSequenceNumber: 2,
					Sender:            "client",
					Receiver:          "server",
					Label:             "my-label",
				},
				expectedMsgID:         2,
				expectedSequenceNumber: 3,
				expectedError:          nil,
			},
			{
				name: "Non-existent incoming message",
				recvSignature: &IncomingMessageSignature{
					MinSequenceNumber: 1,
					Sender:            "1234",
					Receiver:          "5678",
				},
				expectedMsgID:         0,
				expectedSequenceNumber: 0,
				expectedError:          nil,
			},
			{
				name: "Match by roles (message 1)",
				anySignature: &AnyMessageSignature{
					MinSequenceNumber: 1,
					MinConversationID: 1,
					AgentRole:         "client",
					ServerRole:        "server",
				},
				expectedMsgID:         1,
				expectedSequenceNumber: 1,
				expectedError:          nil,
			},
			{
				name: "Match by roles (message 2)",
				anySignature: &AnyMessageSignature{
					MinSequenceNumber: 2,
					MinConversationID: 2,
					AgentRole:         "client",
					ServerRole:        "server",
					Label:             "my-label",
				},
				expectedMsgID:         2,
				expectedSequenceNumber: 3,
				expectedError:          nil,
			},
			{
				name: "Label mismatch",
				sendSignature: &OutgoingMessageSignature{
					MinSequenceNumber: 1,
					ChunkNumber:       0,
					Sender:            "client",
					Receiver:          "server",
					HashSoFar:         "00000000000000000000000000000000",
					Final:             false,
					Label:             "nonexistent",
				},
				expectedMsgID:         0,
				expectedSequenceNumber: 0,
				expectedError:          nil,
			},
			{
				name: "Label match",
				recvSignature: &IncomingMessageSignature{
					MinSequenceNumber: 2,
					Sender:            "client",
					Receiver:          "server",
					Label:             "my-label",
				},
				expectedMsgID:         2,
				expectedSequenceNumber: 3,
				expectedError:          nil,
			},
		}

		for _, test := range tests {
			t.Run(test.name, func(t *testing.T) {
				var chunk *Chunk
				var err error

				if test.sendSignature != nil {
					chunk, err = tx.MatchByOutgoingMsgSig(context.Background(), *test.sendSignature)
				} else if test.recvSignature != nil {
					chunk, err = tx.MatchByIncomingMsgSig(context.Background(), *test.recvSignature)
				} else if test.anySignature != nil {
					chunk, err = tx.MatchByRoles(context.Background(), *test.anySignature)
				} else {
					t.Fatal("Broken test")
				}

				if !errors.Is(err, test.expectedError) {
					t.Errorf("Got %v instead of %v", err, test.expectedError)
				}

				var sequenceNumber int64
				var msgID int64
				if chunk != nil {
					sequenceNumber = chunk.SequenceNumber
					msgID = chunk.MsgID
				}

				if sequenceNumber != test.expectedSequenceNumber {
					t.Errorf(
						"Unexpected SequenceNumber %d instead of %d",
						sequenceNumber,
						test.expectedSequenceNumber,
					)
				}

				if msgID != test.expectedMsgID {
					t.Errorf("Unexpected MsgID %d instead of %d", msgID, test.expectedMsgID)
				}
			})
		}
	})
}

func TestFinalizeConversation(t *testing.T) {
	_, tx := mustOpenDB(t)
	chunks := []Chunk{
		{SequenceNumber: 1, ConversationID: 1, MsgID: 1, ChunkNumber: 0, Sender: "a", Receiver: "b", Data: []byte("1234"), HashSoFar: "00000000000000000000000000000000", Final: false},
		{SequenceNumber: 2, ConversationID: 1, MsgID: 1, ChunkNumber: 1, Sender: "a", Receiver: "b", Data: []byte("5678"), HashSoFar: "00000000000000000000000000000001", Final: true},
		{SequenceNumber: 3, ConversationID: 1, MsgID: 2, ChunkNumber: 0, Sender: "b", Receiver: "a", Data: []byte("90ab"), HashSoFar: "00000000000000000000000000000002", Final: true},
		{SequenceNumber: 4, ConversationID: 2, MsgID: 3, ChunkNumber: 0, Sender: "a", Receiver: "b", Data: []byte("cdef"), HashSoFar: "00000000000000000000000000000003", Final: true},
		{SequenceNumber: 5, ConversationID: 2, MsgID: 4, ChunkNumber: 0, Sender: "a", Receiver: "b", Data: []byte("cdef"), HashSoFar: "00000000000000000000000000000003", Final: true},
	}
	for _, c := range chunks {
		if err := tx.AddChunk(context.Background(), c); err != nil {
			t.Fatalf("AddChunk: %v", err)
		}
	}

	conversationID := int64(1)
	if err := tx.FinalizeConversation(context.Background(), conversationID); err != nil {
		t.Fatalf("FinalizeConversation: %v", err)
	}

	firstMsgSequenceNumbers := []int64{1, 2}
	for _, sequenceNumber := range firstMsgSequenceNumbers {
		chunk, err := tx.GetChunk(context.Background(), sequenceNumber)
		if err != nil {
			t.Fatalf("GetChunk(%d): %v", sequenceNumber, err)
		}
		if chunk.MsgNumber != 0 {
			t.Errorf("expected msgnum=0, on seqnum %d (first message)", sequenceNumber)
		}
		if chunk.EndOfConversation {
			t.Errorf("unexpected endofconv on seqnum %d", sequenceNumber)
		}
	}

	lastChunkSequenceNumbers := []int64{3}
	for _, sequenceNumber := range lastChunkSequenceNumbers {
		chunk, err := tx.GetChunk(context.Background(), sequenceNumber)
		if err != nil {
			t.Fatalf("GetChunk(%d): %v", sequenceNumber, err)
		}
		if chunk.MsgNumber == 0 {
			t.Errorf("unexpected msgnum=0 on seqnum %d", sequenceNumber)
		}
		if !chunk.EndOfConversation {
			t.Errorf("expected endofconv on seqnum %d (last chunk of conv 1)", sequenceNumber)
		}
	}

	otherConversationSequenceNumbers := []int64{4, 5}
	for _, sequenceNumber := range otherConversationSequenceNumbers {
		chunk, err := tx.GetChunk(context.Background(), sequenceNumber)
		if err != nil {
			t.Fatalf("GetChunk(%d): %v", sequenceNumber, err)
		}

		// It was 0 initially, should remain unset
		if chunk.MsgNumber != 0 {
			t.Errorf("unexpected msgnum!=0 on seqnum %d (different conversation)", sequenceNumber)
		}
		if chunk.EndOfConversation {
			t.Errorf("unexpected endofconv on seqnum %d (different conversation)", sequenceNumber)
		}
	}
}

func TestDeleteMessage(t *testing.T) {
	_, tx := mustOpenDB(t)
	chunks := []Chunk{
		{SequenceNumber: 1, ConversationID: 1, MsgID: 1, ChunkNumber: 0, Sender: "a", Receiver: "b", Data: []byte("1234"), HashSoFar: "00000000000000000000000000000000", Final: false},
		{SequenceNumber: 2, ConversationID: 1, MsgID: 1, ChunkNumber: 1, Sender: "a", Receiver: "b", Data: []byte("5678"), HashSoFar: "00000000000000000000000000000001", Final: true},
		{SequenceNumber: 3, ConversationID: 1, MsgID: 2, ChunkNumber: 0, Sender: "b", Receiver: "a", Data: []byte("90ab"), HashSoFar: "00000000000000000000000000000002", Final: false},
		{SequenceNumber: 4, ConversationID: 1, MsgID: 2, ChunkNumber: 0, Sender: "b", Receiver: "a", Data: []byte("90ab"), HashSoFar: "00000000000000000000000000000003", Final: true},
	}
	for _, c := range chunks {
		if err := tx.AddChunk(context.Background(), c); err != nil {
			t.Fatalf("AddChunk: %v", err)
		}
	}

	msgIDToDelete := int64(2)
	associatedConversationID := int64(1)

	if err := tx.DeleteMessage(context.Background(), associatedConversationID, msgIDToDelete); err != nil {
		t.Fatalf("DeleteMessage: %v", err)
	}

	deletedSequenceNumbers := []int64{3, 4}
	for _, sequenceNumber := range deletedSequenceNumbers {
		chunk, err := tx.GetChunk(context.Background(), sequenceNumber)
		if err != nil {
			t.Fatalf("GetChunk(%d): %v", sequenceNumber, err)
		}
		if chunk != nil {
			t.Errorf("deleted message chunk with seqnum=%d should be gone", sequenceNumber)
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
