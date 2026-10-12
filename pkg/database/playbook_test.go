// database_test.go
package database

import (
	"context"
	"errors"
	"testing"

	"github.com/ivknv/netpb/pkg/types"
)

func mustOpenDB(t *testing.T) (*Playbook, *PlaybookTx) {
	t.Helper()

	testChunkSize := 4
	db, err := OpenPlaybook(
		context.Background(),
		"file::memory:?cache=shared",
		testChunkSize,
		true,
		true,
	)
	if err != nil {
		t.Fatalf("OpenPlaybook(): %v", err)
	}

	tx, err := db.Begin()
	if err != nil {
		t.Fatalf("Playbook.Begin(): %v", err)
	}

	t.Cleanup(func() {
		err := tx.Commit()
		if err != nil {
			t.Errorf("Playbook.Close(): %v", err)
		}

		err = db.Close()
		if err != nil {
			t.Fatalf("Playbook.Close(): %v", err)
		}
	})

	return db, tx
}

func TestPlaybook(t *testing.T) {
	t.Run("Add and then get chunk", func(t *testing.T) {
		_, tx := mustOpenDB(t)
		expectedChunk := types.Chunk{
			SequenceNumber: 1,
			ConversationID: 1,
			Slot:           3,
			ChunkNumber:    0,
			Sender:         "client",
			Receiver:       "server",
			Data:           "1234",
			HashSoFar:      "00000000000000000000000000000000",
			EndOfMessage:   true,
			MsgNumber:      0,
			EndOfStream:    false,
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
			t.Errorf("PlaybookTx.GetChunkCount(): %v", err)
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

		chunks := []types.Chunk{
			{
				SequenceNumber: 1,
				ConversationID: 1,
				Slot:           0,
				ChunkNumber:    0,
				Sender:         "client",
				Receiver:       "server",
				Data:           "1234",
				HashSoFar:      "00000000000000000000000000000000",
				PreviousHash:   "",
				MsgNumber:      0,
			},
			{
				SequenceNumber: 2,
				ConversationID: 1,
				Slot:           0,
				MsgNumber:      0,
				ChunkNumber:    1,
				Sender:         "client",
				Receiver:       "server",
				Data:           "5678",
				HashSoFar:      "00000000000000000000000000000001",
				PreviousHash:   "00000000000000000000000000000000",
				EndOfMessage:   true,
			},
			{
				SequenceNumber: 3,
				ConversationID: 2,
				Slot:           0,
				MsgNumber:      0,
				ChunkNumber:    0,
				Sender:         "client",
				Receiver:       "server",
				Data:           "1234",
				HashSoFar:      "00000000000000000000000000000000",
				PreviousHash:   "",
				EndOfMessage:   false,
			},
			{
				SequenceNumber: 4,
				ConversationID: 1,
				Slot:           0,
				MsgNumber:      1,
				ChunkNumber:    0,
				Sender:         "server",
				Receiver:       "client",
				Data:           "resp",
				HashSoFar:      "00000000000000000000000000000004",
				PreviousHash:   "00000000000000000000000000000001",
				EndOfMessage:   true,
			},
			{
				SequenceNumber:    5,
				ConversationID:    1,
				Slot:              0,
				MsgNumber:         2,
				ChunkNumber:       0,
				Sender:            "server",
				Receiver:          "client",
				Data:              "",
				HashSoFar:         "00000000000000000000000000000014",
				PreviousHash:      "00000000000000000000000000000004",
				EndOfMessage:      true,
				EndOfStream:       true,
				EndOfConversation: true,
			},
			{
				SequenceNumber: 6,
				ConversationID: 2,
				Slot:           0,
				MsgNumber:      0,
				ChunkNumber:    1,
				Sender:         "client",
				Receiver:       "server",
				Data:           "6789",
				HashSoFar:      "00000000000000000000000000000002",
				PreviousHash:   "00000000000000000000000000000000",
				EndOfMessage:   true,
			},
			{
				SequenceNumber: 7,
				ConversationID: 2,
				Slot:           0,
				MsgNumber:      1,
				ChunkNumber:    0,
				Sender:         "server",
				Receiver:       "client",
				Data:           "9876",
				HashSoFar:      "00000000000000000000000000000005",
				PreviousHash:   "00000000000000000000000000000002",
				EndOfMessage:   true,
			},
			{
				SequenceNumber:    8,
				ConversationID:    2,
				Slot:              0,
				MsgNumber:         2,
				ChunkNumber:       0,
				Sender:            "server",
				Receiver:          "client",
				Data:              "",
				HashSoFar:         "00000000000000000000000000000015",
				PreviousHash:      "00000000000000000000000000000005",
				EndOfMessage:      true,
				EndOfStream:       true,
				EndOfConversation: true,
			},
			{
				SequenceNumber: 9,
				ConversationID: 3,
				Slot:           0,
				MsgNumber:      0,
				ChunkNumber:    0,
				Sender:         "client",
				Receiver:       "server",
				Data:           "1234",
				HashSoFar:      "00000000000000000000000000000000",
				PreviousHash:   "",
				EndOfMessage:   false,
			},
			{
				SequenceNumber: 10,
				ConversationID: 3,
				Slot:           0,
				MsgNumber:      0,
				ChunkNumber:    1,
				Sender:         "client",
				Receiver:       "server",
				Data:           "1111",
				HashSoFar:      "00000000000000000000000000000009",
				PreviousHash:   "00000000000000000000000000000000",
				EndOfMessage:   true,
			},
			{
				SequenceNumber:    11,
				ConversationID:    3,
				Slot:              0,
				MsgNumber:         1,
				ChunkNumber:       0,
				Sender:            "client",
				Receiver:          "server",
				Data:              "",
				HashSoFar:         "00000000000000000000000000000019",
				PreviousHash:      "00000000000000000000000000000009",
				EndOfMessage:      true,
				EndOfStream:       true,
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
			contentSignature       *ContentSignature
			directionSignature     *DirectionSignature
			expectedSequenceNumber types.SequenceNumber
			expectedError          error
		}{
			{
				name: "Ambiguous message",
				contentSignature: &ContentSignature{
					MinSequenceNumber: 1,
					HashSoFar:         "00000000000000000000000000000000",
				},
				expectedSequenceNumber: 1,
				expectedError:          nil,
			},
			{
				name: "Message 1",
				contentSignature: &ContentSignature{
					MinSequenceNumber: 1,
					HashSoFar:         "00000000000000000000000000000001",
				},
				expectedSequenceNumber: 2,
				expectedError:          nil,
			},
			{
				name: "Message 2",
				contentSignature: &ContentSignature{
					MinSequenceNumber: 1,
					HashSoFar:         "00000000000000000000000000000002",
				},
				expectedSequenceNumber: 6,
				expectedError:          nil,
			},
			{
				name: "Non-existent outgoing message",
				contentSignature: &ContentSignature{
					MinSequenceNumber: 1,
					HashSoFar:         "99999999999999999999999999999999",
				},
				expectedSequenceNumber: 0,
				expectedError:          nil,
			},
			{
				name: "Match by direction (chunk 1)",
				directionSignature: &DirectionSignature{
					MinSequenceNumber: 1,
					PreviousHash:      "",
					Sender:            "client",
					Receiver:          "server",
				},
				expectedSequenceNumber: 1,
				expectedError:          nil,
			},
			{
				name: "Match by direction (chunk 4)",
				directionSignature: &DirectionSignature{
					MinSequenceNumber: 1,
					Slot:              0,
					Sender:            "server",
					Receiver:          "client",
					PreviousHash:      "00000000000000000000000000000001",
				},
				expectedSequenceNumber: 4,
				expectedError:          nil,
			},
			{
				name: "Match by direction (bad previous hash)",
				directionSignature: &DirectionSignature{
					MinSequenceNumber: 1,
					Slot:              0,
					Sender:            "server",
					Receiver:          "client",
					PreviousHash:      "00000000000000000000000000001234",
				},
				expectedSequenceNumber: 0,
				expectedError:          nil,
			},
		}

		for _, test := range tests {
			t.Run(test.name, func(t *testing.T) {
				var chunk *types.Chunk
				var err error

				if test.contentSignature != nil {
					for c, e := range tx.MatchByContent(context.Background(), *test.contentSignature) {
						chunk, err = c, e
						break
					}
				} else if test.directionSignature != nil {
					for c, e := range tx.MatchByDirection(context.Background(), *test.directionSignature) {
						chunk, err = c, e
						break
					}
				} else {
					t.Fatal("Broken test")
				}

				if !errors.Is(err, test.expectedError) {
					t.Errorf("Got %v instead of %v", err, test.expectedError)
				}

				var sequenceNumber types.SequenceNumber
				if chunk != nil {
					sequenceNumber = chunk.SequenceNumber
				}

				if sequenceNumber != test.expectedSequenceNumber {
					t.Errorf(
						"Unexpected SequenceNumber %d instead of %d",
						sequenceNumber,
						test.expectedSequenceNumber,
					)
				}
			})
		}
	})
}
