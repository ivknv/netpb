package record

import (
	"testing"

	"github.com/ivknv/netpb/internal/common"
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
					HashSoFar:      "c4f80261a53486e9c85f08354e61023b",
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
					HashSoFar:      "c1f5f2b85d4c08d9ca933a62d6319ba3",
					PreviousHash:   "c4f80261a53486e9c85f08354e61023b",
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
					HashSoFar:      "d7cd1e43a24112470bbdc1075929c7ff",
					PreviousHash:   "c1f5f2b85d4c08d9ca933a62d6319ba3",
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
					HashSoFar:      "36105e8c84e254ebb560237ab0015b4b",
					PreviousHash:   "d7cd1e43a24112470bbdc1075929c7ff",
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
					HashSoFar:      "c49b26b9f5d2f419a316d1bd45a10d57",
					PreviousHash:   "36105e8c84e254ebb560237ab0015b4b",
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
					HashSoFar:         "6024250ad14aea268242eff894504b65",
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
					HashSoFar:         "4cdf5abd9223257f38f3ff87eb407fc2",
					PreviousHash:      "6024250ad14aea268242eff894504b65",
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
					HashSoFar:         "ab4407bda4853672ad65183f6ceff1ff",
					PreviousHash:      "4cdf5abd9223257f38f3ff87eb407fc2",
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
					HashSoFar:         "a84357d083a0f1173938dad53fdc959a",
					PreviousHash:      "ab4407bda4853672ad65183f6ceff1ff",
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
			hasher := common.NewChunkHasher()
			writer := NewMessageWriter(&output, hasher, test.msgHeaders, test.chunkSize)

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
