// database_test.go
package database

import (
	"context"
	"errors"
	"testing"
)

func mustOpenDB(t *testing.T) (*Playbook, *PlaybookTx) {
	t.Helper()

	testChunkSize := 4
	db, err := OpenPlaybook(context.Background(), "file::memory:?cache=shared", testChunkSize, true)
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
		expectedChunk := Chunk{
			SequenceNumber: 1,
			StreamID:       1,
			MsgID:          1,
			ChunkNumber:    0,
			Sender:         "client",
			Receiver:       "server",
			Data:           []byte("1234"),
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

		chunks := []Chunk{
			{
				SequenceNumber: 1,
				StreamID:       1,
				MsgID:          1,
				ChunkNumber:    0,
				Sender:         "client",
				Receiver:       "server",
				Data:           []byte("1234"),
				HashSoFar:      "00000000000000000000000000000000",
				EndOfMessage:   false,
				MsgNumber:      0,
				EndOfStream:    false,
			},
			{
				SequenceNumber: 2,
				StreamID:       1,
				MsgID:          1,
				ChunkNumber:    1,
				Sender:         "client",
				Receiver:       "server",
				Data:           []byte("5678"),
				HashSoFar:      "00000000000000000000000000000001",
				EndOfMessage:   true,
				MsgNumber:      0,
				EndOfStream:    false,
			},
			{
				SequenceNumber: 3,
				StreamID:       2,
				MsgID:          2,
				ChunkNumber:    0,
				Sender:         "client",
				Receiver:       "server",
				Data:           []byte("1234"),
				HashSoFar:      "00000000000000000000000000000000",
				EndOfMessage:   false,
				MsgNumber:      0,
				EndOfStream:    false,
				Info:           "my-info",
			},
			{
				SequenceNumber: 4,
				StreamID:       1,
				MsgID:          3,
				ChunkNumber:    0,
				Sender:         "server",
				Receiver:       "client",
				Data:           []byte("resp"),
				HashSoFar:      "00000000000000000000000000000004",
				EndOfMessage:   true,
				MsgNumber:      1,
				EndOfStream:    true,
			},
			{
				SequenceNumber: 5,
				StreamID:       2,
				MsgID:          2,
				ChunkNumber:    1,
				Sender:         "client",
				Receiver:       "server",
				Data:           []byte("6789"),
				HashSoFar:      "00000000000000000000000000000002",
				EndOfMessage:   true,
				MsgNumber:      0,
				EndOfStream:    false,
				Info:           "my-info",
			},
			{
				SequenceNumber: 6,
				StreamID:       2,
				MsgID:          4,
				ChunkNumber:    0,
				Sender:         "server",
				Receiver:       "client",
				Data:           []byte("9876"),
				HashSoFar:      "00000000000000000000000000000005",
				EndOfMessage:   true,
				MsgNumber:      1,
				EndOfStream:    true,
			},
			{
				SequenceNumber: 7,
				StreamID:       3,
				MsgID:          5,
				ChunkNumber:    0,
				Sender:         "client",
				Receiver:       "server",
				Data:           []byte("1234"),
				HashSoFar:      "00000000000000000000000000000000",
				EndOfMessage:   false,
				MsgNumber:      0,
				EndOfStream:    false,
			},
			{
				SequenceNumber: 8,
				StreamID:       3,
				MsgID:          5,
				ChunkNumber:    1,
				Sender:         "client",
				Receiver:       "server",
				Data:           []byte("1111"),
				HashSoFar:      "00000000000000000000000000000009",
				EndOfMessage:   true,
				MsgNumber:      0,
				EndOfStream:    true,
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
			expectedMsgID          int64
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
					EndOfMessage:      false,
				},
				expectedMsgID:          0,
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
					EndOfMessage:      true,
				},
				expectedMsgID:          1,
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
					EndOfMessage:      true,
				},
				expectedMsgID:          2,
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
					EndOfMessage:      false,
				},
				expectedMsgID:          0,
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
				expectedMsgID:          1,
				expectedSequenceNumber: 1,
				expectedError:          nil,
			},
			{
				name: "Incoming message 2",
				recvSignature: &IncomingMessageSignature{
					MinSequenceNumber: 2,
					Sender:            "client",
					Receiver:          "server",
				},
				expectedMsgID:          2,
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
				expectedMsgID:          0,
				expectedSequenceNumber: 0,
				expectedError:          nil,
			},
			{
				name: "Match by roles (message 1)",
				anySignature: &AnyMessageSignature{
					MinSequenceNumber: 1,
					MinStreamID:       1,
					AgentRole:         "client",
					ServerRole:        "server",
				},
				expectedMsgID:          1,
				expectedSequenceNumber: 1,
				expectedError:          nil,
			},
			{
				name: "Match by roles (message 2)",
				anySignature: &AnyMessageSignature{
					MinSequenceNumber: 2,
					MinStreamID:       2,
					AgentRole:         "client",
					ServerRole:        "server",
				},
				expectedMsgID:          2,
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

func TestFinalizeStream(t *testing.T) {
	_, tx := mustOpenDB(t)
	chunks := []Chunk{
		{SequenceNumber: 1, StreamID: 1, MsgID: 1, ChunkNumber: 0, Sender: "a", Receiver: "b", Data: []byte("1234"), HashSoFar: "00000000000000000000000000000000", EndOfMessage: false},
		{SequenceNumber: 2, StreamID: 1, MsgID: 1, ChunkNumber: 1, Sender: "a", Receiver: "b", Data: []byte("5678"), HashSoFar: "00000000000000000000000000000001", EndOfMessage: true},
		{SequenceNumber: 3, StreamID: 1, MsgID: 2, ChunkNumber: 0, Sender: "b", Receiver: "a", Data: []byte("90ab"), HashSoFar: "00000000000000000000000000000002", EndOfMessage: true},
		{SequenceNumber: 4, StreamID: 2, MsgID: 3, ChunkNumber: 0, Sender: "a", Receiver: "b", Data: []byte("cdef"), HashSoFar: "00000000000000000000000000000003", EndOfMessage: true},
		{SequenceNumber: 5, StreamID: 2, MsgID: 4, ChunkNumber: 0, Sender: "a", Receiver: "b", Data: []byte("cdef"), HashSoFar: "00000000000000000000000000000003", EndOfMessage: true},
	}
	for _, c := range chunks {
		if err := tx.AddChunk(context.Background(), c); err != nil {
			t.Fatalf("AddChunk: %v", err)
		}
	}

	streamID := int64(1)
	if err := tx.FinalizeStream(context.Background(), streamID); err != nil {
		t.Fatalf("FinalizeStream: %v", err)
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
		if chunk.EndOfStream {
			t.Errorf("unexpected endofstream on seqnum %d", sequenceNumber)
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
		if !chunk.EndOfStream {
			t.Errorf("expected endofstream on seqnum %d (last chunk of stream 1)", sequenceNumber)
		}
	}

	otherStreamSequenceNumbers := []int64{4, 5}
	for _, sequenceNumber := range otherStreamSequenceNumbers {
		chunk, err := tx.GetChunk(context.Background(), sequenceNumber)
		if err != nil {
			t.Fatalf("GetChunk(%d): %v", sequenceNumber, err)
		}

		// It was 0 initially, should remain unset
		if chunk.MsgNumber != 0 {
			t.Errorf("unexpected msgnum!=0 on seqnum %d (different stream)", sequenceNumber)
		}
		if chunk.EndOfStream {
			t.Errorf("unexpected endofstream on seqnum %d (different stream)", sequenceNumber)
		}
	}
}

func TestGetMessageLength(t *testing.T) {
	_, tx := mustOpenDB(t)
	chunks := []Chunk{
		{SequenceNumber: 1, StreamID: 1, MsgID: 1, ChunkNumber: 0, Sender: "a", Receiver: "b", Data: []byte("1234"), HashSoFar: "00000000000000000000000000000000", EndOfMessage: false},
		{SequenceNumber: 2, StreamID: 1, MsgID: 1, ChunkNumber: 1, Sender: "a", Receiver: "b", Data: []byte("5678"), HashSoFar: "00000000000000000000000000000001", EndOfMessage: true},
		{SequenceNumber: 3, StreamID: 1, MsgID: 2, ChunkNumber: 0, Sender: "b", Receiver: "a", Data: []byte("90ab"), HashSoFar: "00000000000000000000000000000002", EndOfMessage: true},
		{SequenceNumber: 4, StreamID: 2, MsgID: 3, ChunkNumber: 0, Sender: "a", Receiver: "b", Data: []byte("xy"), HashSoFar: "00000000000000000000000000000003", EndOfMessage: true},
	}
	for _, c := range chunks {
		if err := tx.AddChunk(context.Background(), c); err != nil {
			t.Fatalf("AddChunk: %v", err)
		}
	}

	tests := []struct {
		name           string
		msgID          int64
		expectedLength int64
		expectedError  error
	}{
		{name: "Multi-chunk message", msgID: 1, expectedLength: 8, expectedError: nil},
		{name: "Single full chunk message", msgID: 2, expectedLength: 4, expectedError: nil},
		{name: "Single short chunk message", msgID: 3, expectedLength: 2, expectedError: nil},
		{name: "Non-existent message", msgID: 999, expectedLength: 0, expectedError: ErrMessageNotFound},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			length, err := tx.GetMessageLength(context.Background(), test.msgID)
			if !errors.Is(err, test.expectedError) {
				t.Errorf("Got error %v instead of %v", err, test.expectedError)
			}
			if length != test.expectedLength {
				t.Errorf("Unexpected length %d instead of %d", length, test.expectedLength)
			}
		})
	}
}

func TestGetMinMessageLength(t *testing.T) {
	_, tx := mustOpenDB(t)
	chunks := []Chunk{
		{SequenceNumber: 1, StreamID: 1, MsgID: 1, ChunkNumber: 0, Sender: "a", Receiver: "b", Data: []byte("1234"), HashSoFar: "00000000000000000000000000000000", EndOfMessage: false},
		{SequenceNumber: 2, StreamID: 1, MsgID: 1, ChunkNumber: 1, Sender: "a", Receiver: "b", Data: []byte("5678"), HashSoFar: "00000000000000000000000000000001", EndOfMessage: true},
		{SequenceNumber: 3, StreamID: 2, MsgID: 2, ChunkNumber: 0, Sender: "a", Receiver: "b", Data: []byte("abcd"), HashSoFar: "00000000000000000000000000000002", EndOfMessage: true},
		{SequenceNumber: 4, StreamID: 3, MsgID: 3, ChunkNumber: 0, Sender: "a", Receiver: "b", Data: []byte("xy"), HashSoFar: "00000000000000000000000000000003", EndOfMessage: true},
		{SequenceNumber: 5, StreamID: 4, MsgID: 4, ChunkNumber: 0, Sender: "b", Receiver: "a", Data: []byte("zz"), HashSoFar: "00000000000000000000000000000004", EndOfMessage: true},
	}
	for _, c := range chunks {
		if err := tx.AddChunk(context.Background(), c); err != nil {
			t.Fatalf("AddChunk: %v", err)
		}
	}

	tests := []struct {
		name           string
		signature      MinMessageLengthSignature
		expectedLength int64
		expectedError  error
	}{
		{
			name:           "All a->b, no min length",
			signature:      MinMessageLengthSignature{MinSequenceNumber: 1, MinStreamID: 1, Sender: "a", Receiver: "b", MinLength: 0},
			expectedLength: 2,
			expectedError:  nil,
		},
		{
			name:           "a->b, min length 4",
			signature:      MinMessageLengthSignature{MinSequenceNumber: 1, MinStreamID: 1, Sender: "a", Receiver: "b", MinLength: 3},
			expectedLength: 4,
			expectedError:  nil,
		},
		{
			name:           "a->b, min length 8",
			signature:      MinMessageLengthSignature{MinSequenceNumber: 1, MinStreamID: 1, Sender: "a", Receiver: "b", MinLength: 8},
			expectedLength: 8,
			expectedError:  nil,
		},
		{
			name:           "a->b, min length 9 (none)",
			signature:      MinMessageLengthSignature{MinSequenceNumber: 1, MinStreamID: 1, Sender: "a", Receiver: "b", MinLength: 9},
			expectedLength: 0,
			expectedError:  ErrMessageNotFound,
		},
		{
			name:           "Role filter b->a",
			signature:      MinMessageLengthSignature{MinSequenceNumber: 1, MinStreamID: 1, Sender: "b", Receiver: "a", MinLength: 0},
			expectedLength: 2,
			expectedError:  nil,
		},
		{
			name:           "Min sequence number 3",
			signature:      MinMessageLengthSignature{MinSequenceNumber: 3, MinStreamID: 1, Sender: "a", Receiver: "b", MinLength: 0},
			expectedLength: 2,
			expectedError:  nil,
		},
		{
			name:           "Min stream id 2",
			signature:      MinMessageLengthSignature{MinSequenceNumber: 1, MinStreamID: 2, Sender: "a", Receiver: "b", MinLength: 0},
			expectedLength: 2,
			expectedError:  nil,
		},
		{
			name:           "Non-existent role pair",
			signature:      MinMessageLengthSignature{MinSequenceNumber: 1, MinStreamID: 1, Sender: "x", Receiver: "y", MinLength: 0},
			expectedLength: 0,
			expectedError:  ErrMessageNotFound,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			length, err := tx.GetMinMessageLength(context.Background(), test.signature)
			if !errors.Is(err, test.expectedError) {
				t.Errorf("Got error %v instead of %v", err, test.expectedError)
			}
			if length != test.expectedLength {
				t.Errorf("Unexpected length %d instead of %d", length, test.expectedLength)
			}
		})
	}
}

func TestDeleteMessage(t *testing.T) {
	_, tx := mustOpenDB(t)
	chunks := []Chunk{
		{SequenceNumber: 1, StreamID: 1, MsgID: 1, ChunkNumber: 0, Sender: "a", Receiver: "b", Data: []byte("1234"), HashSoFar: "00000000000000000000000000000000", EndOfMessage: false},
		{SequenceNumber: 2, StreamID: 1, MsgID: 1, ChunkNumber: 1, Sender: "a", Receiver: "b", Data: []byte("5678"), HashSoFar: "00000000000000000000000000000001", EndOfMessage: true},
		{SequenceNumber: 3, StreamID: 1, MsgID: 2, ChunkNumber: 0, Sender: "b", Receiver: "a", Data: []byte("90ab"), HashSoFar: "00000000000000000000000000000002", EndOfMessage: false},
		{SequenceNumber: 4, StreamID: 1, MsgID: 2, ChunkNumber: 0, Sender: "b", Receiver: "a", Data: []byte("90ab"), HashSoFar: "00000000000000000000000000000003", EndOfMessage: true},
	}
	for _, c := range chunks {
		if err := tx.AddChunk(context.Background(), c); err != nil {
			t.Fatalf("AddChunk: %v", err)
		}
	}

	msgIDToDelete := int64(2)
	associatedStreamID := int64(1)

	if err := tx.DeleteMessage(context.Background(), associatedStreamID, msgIDToDelete); err != nil {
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
