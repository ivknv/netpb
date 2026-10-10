package record

import (
	"testing"

	"github.com/ivknv/netpb/pkg/database"
	"github.com/ivknv/netpb/pkg/types"
)

type testMessageWriterOutput struct {
	chunks             []database.Chunk
	lastSequenceNumber types.SequenceNumber
}

func (o *testMessageWriterOutput) WriteChunk(chunk database.Chunk) error {
	chunk.SequenceNumber = o.lastSequenceNumber + 1

	o.chunks = append(o.chunks, chunk)
	o.lastSequenceNumber = chunk.SequenceNumber

	return nil
}

func (o *testMessageWriterOutput) Close() error {
	return nil
}

func TestMessageWriter(t *testing.T) {
	tests := []struct {
		name           string
		msgHeaders     MessageHeaders
		chunkSize      int
		chunksToWrite  []string
		expectedChunks []database.Chunk
	}{
		{
			name: "Test 1",
			msgHeaders: MessageHeaders{
				ConversationID:    1,
				Slot:              123,
				Sender:            "client",
				Receiver:          "server",
				MsgNumber:         0,
				EndOfStream:       false,
				EndOfConversation: false,
			},
			chunkSize:     8,
			chunksToWrite: []string{"some chunk of data", "another chunk of data"},
			expectedChunks: []database.Chunk{
				{
					SequenceNumber: 1,
					ConversationID: 1,
					Slot:           123,
					MsgNumber:      0,
					ChunkNumber:    0,
					Sender:         "client",
					Receiver:       "server",
					Data:           "some chu",
					HashSoFar:      "b432b876eb0c4e262b9d8fed01162720",
					PreviousHash:   "",
					EndOfMessage:   false,
				},
				{
					SequenceNumber: 2,
					ConversationID: 1,
					Slot:           123,
					MsgNumber:      0,
					ChunkNumber:    1,
					Sender:         "client",
					Receiver:       "server",
					Data:           "nk of da",
					HashSoFar:      "d31778cc0aacea0b042169acad7b2e27",
					PreviousHash:   "b432b876eb0c4e262b9d8fed01162720",
					EndOfMessage:   false,
				},
				{
					SequenceNumber: 3,
					ConversationID: 1,
					Slot:           123,
					MsgNumber:      0,
					ChunkNumber:    2,
					Sender:         "client",
					Receiver:       "server",
					Data:           "taanothe",
					HashSoFar:      "1f2fd6837c204f17df26656efa2b9846",
					PreviousHash:   "d31778cc0aacea0b042169acad7b2e27",
					EndOfMessage:   false,
				},
				{
					SequenceNumber: 4,
					ConversationID: 1,
					Slot:           123,
					MsgNumber:      0,
					ChunkNumber:    3,
					Sender:         "client",
					Receiver:       "server",
					Data:           "r chunk ",
					HashSoFar:      "9c3fd88828d3dddb63024cdd9192c190",
					PreviousHash:   "1f2fd6837c204f17df26656efa2b9846",
					EndOfMessage:   false,
				},
				{
					SequenceNumber: 5,
					ConversationID: 1,
					Slot:           123,
					MsgNumber:      0,
					ChunkNumber:    4,
					Sender:         "client",
					Receiver:       "server",
					Data:           "of data",
					HashSoFar:      "20945825153d421cceb3932a2542d108",
					PreviousHash:   "9c3fd88828d3dddb63024cdd9192c190",
					EndOfMessage:   true,
				},
			},
		},
		{
			name: "Test 2",
			msgHeaders: MessageHeaders{
				ConversationID:    1,
				Slot:              456,
				Sender:            "server",
				Receiver:          "client",
				MsgNumber:         3,
				EndOfStream:       true,
				EndOfConversation: true,
			},
			chunkSize:     8,
			chunksToWrite: []string{"example data", "1234", "more data"},
			expectedChunks: []database.Chunk{
				{
					SequenceNumber:    1,
					ConversationID:    1,
					Slot:              456,
					MsgNumber:         3,
					ChunkNumber:       0,
					Sender:            "server",
					Receiver:          "client",
					Data:              "example ",
					HashSoFar:         "8aebe271c83fff2653d1712b486da9b0",
					PreviousHash:      "",
					EndOfMessage:      false,
					EndOfStream:       true,
					EndOfConversation: true,
				},
				{
					SequenceNumber:    2,
					ConversationID:    1,
					Slot:              456,
					MsgNumber:         3,
					ChunkNumber:       1,
					Sender:            "server",
					Receiver:          "client",
					Data:              "data1234",
					HashSoFar:         "b293c58fdb8530d38c5ab114c5aca264",
					PreviousHash:      "8aebe271c83fff2653d1712b486da9b0",
					EndOfMessage:      false,
					EndOfStream:       true,
					EndOfConversation: true,
				},
				{
					SequenceNumber:    3,
					ConversationID:    1,
					Slot:              456,
					MsgNumber:         3,
					ChunkNumber:       2,
					Sender:            "server",
					Receiver:          "client",
					Data:              "more dat",
					HashSoFar:         "eb80aafb19dcb77105b6c76dfaaa89e1",
					PreviousHash:      "b293c58fdb8530d38c5ab114c5aca264",
					EndOfMessage:      false,
					EndOfStream:       true,
					EndOfConversation: true,
				},
				{
					SequenceNumber:    4,
					ConversationID:    1,
					Slot:              456,
					MsgNumber:         3,
					ChunkNumber:       3,
					Sender:            "server",
					Receiver:          "client",
					Data:              "a",
					HashSoFar:         "c3ad066a30c731cb4d85431d1f439a58",
					PreviousHash:      "eb80aafb19dcb77105b6c76dfaaa89e1",
					EndOfMessage:      true,
					EndOfStream:       true,
					EndOfConversation: true,
				},
			},
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			output := testMessageWriterOutput{}
			writer := NewMessageWriter(&output, "", test.msgHeaders, test.chunkSize)

			for _, dataChunk := range test.chunksToWrite {
				_, err := writer.Write([]byte(dataChunk))
				if err != nil {
					t.Fatalf("writer.Write(): %v", err)
				}
			}

			err := writer.Flush()
			if err != nil {
				t.Fatalf("writer.Flush(): %v", err)
			}

			if len(output.chunks) != len(test.expectedChunks) {
				t.Fatalf("Unexpected number of written chunks: %d", len(output.chunks))
			}

			for i := range output.chunks {
				if !output.chunks[i].Equal(test.expectedChunks[i]) {
					t.Errorf("Chunk %d does not match the expected chunk", i)
				}
			}
		})
	}
}
