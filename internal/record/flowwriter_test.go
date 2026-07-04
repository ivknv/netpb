package record

import (
	"bytes"
	"strings"
	"testing"

	"github.com/ivknv/netpb/pkg/database"
)

type testFlowWriterOutput struct {
	chunks             []database.Chunk
	lastSequenceNumber int64
}

func (o *testFlowWriterOutput) WriteChunk(chunk database.Chunk) error {
	chunk.SequenceNumber = o.lastSequenceNumber + 1
	chunk.Data = bytes.Clone(chunk.Data)
	chunk.HashSoFar = strings.Clone(chunk.HashSoFar)

	o.chunks = append(o.chunks, chunk)
	o.lastSequenceNumber = chunk.SequenceNumber

	return nil
}

func (o *testFlowWriterOutput) Close() error {
	return nil
}

func TestChunkWriter(t *testing.T) {
	tests := []struct {
		name           string
		flowHeaders    FlowHeaders
		chunkSize      int
		chunksToWrite  []string
		expectedChunks []database.Chunk
	}{
		{
			name: "Test 1",
			flowHeaders: FlowHeaders{
				ConversationID:      1,
				FlowID:              1,
				Sender:              "client",
				Receiver:            "server",
				StartOfConversation: true,
			},
			chunkSize:     8,
			chunksToWrite: []string{"some chunk of data", "another chunk of data"},
			expectedChunks: []database.Chunk{
				{
					SequenceNumber:      1,
					ConversationID:      1,
					FlowID:              1,
					ChunkNumber:         0,
					Sender:              "client",
					Receiver:            "server",
					Data:                []byte("some chu"),
					HashSoFar:           "223195634a70889222a35181a1451a4b",
					Final:               false,
					StartOfConversation: true,
				},
				{
					SequenceNumber:      2,
					ConversationID:      1,
					FlowID:              1,
					ChunkNumber:         1,
					Sender:              "client",
					Receiver:            "server",
					Data:                []byte("nk of da"),
					HashSoFar:           "6692783c12adf0b88dd7f9633ebfc346",
					Final:               false,
					StartOfConversation: true,
				},
				{
					SequenceNumber:      3,
					ConversationID:      1,
					FlowID:              1,
					ChunkNumber:         2,
					Sender:              "client",
					Receiver:            "server",
					Data:                []byte("taanothe"),
					HashSoFar:           "a3757c7a0bcc6e2b30537456530c9559",
					Final:               false,
					StartOfConversation: true,
				},
				{
					SequenceNumber:      4,
					ConversationID:      1,
					FlowID:              1,
					ChunkNumber:         3,
					Sender:              "client",
					Receiver:            "server",
					Data:                []byte("r chunk "),
					HashSoFar:           "16152f21120807fcb2eadcbd8f6c0b9a",
					Final:               false,
					StartOfConversation: true,
				},
				{
					SequenceNumber:      5,
					ConversationID:      1,
					FlowID:              1,
					ChunkNumber:         4,
					Sender:              "client",
					Receiver:            "server",
					Data:                []byte("of data"),
					HashSoFar:           "ab5d0a124669670d01e67af4a018d6e7",
					Final:               true,
					StartOfConversation: true,
				},
			},
		},
		{
			name: "Test 2",
			flowHeaders: FlowHeaders{
				ConversationID:      1,
				FlowID:              1,
				Sender:              "client",
				Receiver:            "server",
				StartOfConversation: true,
				Label:               "test-label",
				Info:                "{\"test\": 1}",
			},
			chunkSize:     8,
			chunksToWrite: []string{"some chunk of data", "another chunk of data"},
			expectedChunks: []database.Chunk{
				{
					SequenceNumber:      1,
					ConversationID:      1,
					FlowID:              1,
					ChunkNumber:         0,
					Sender:              "client",
					Receiver:            "server",
					Data:                []byte("some chu"),
					HashSoFar:           "223195634a70889222a35181a1451a4b",
					Final:               false,
					StartOfConversation: true,
					Label:               "test-label",
					Info:                "{\"test\": 1}",
				},
				{
					SequenceNumber:      2,
					ConversationID:      1,
					FlowID:              1,
					ChunkNumber:         1,
					Sender:              "client",
					Receiver:            "server",
					Data:                []byte("nk of da"),
					HashSoFar:           "6692783c12adf0b88dd7f9633ebfc346",
					Final:               false,
					StartOfConversation: true,
					Label:               "test-label",
				},
				{
					SequenceNumber:      3,
					ConversationID:      1,
					FlowID:              1,
					ChunkNumber:         2,
					Sender:              "client",
					Receiver:            "server",
					Data:                []byte("taanothe"),
					HashSoFar:           "a3757c7a0bcc6e2b30537456530c9559",
					Final:               false,
					StartOfConversation: true,
					Label:               "test-label",
				},
				{
					SequenceNumber:      4,
					ConversationID:      1,
					FlowID:              1,
					ChunkNumber:         3,
					Sender:              "client",
					Receiver:            "server",
					Data:                []byte("r chunk "),
					HashSoFar:           "16152f21120807fcb2eadcbd8f6c0b9a",
					Final:               false,
					StartOfConversation: true,
					Label:               "test-label",
				},
				{
					SequenceNumber:      5,
					ConversationID:      1,
					FlowID:              1,
					ChunkNumber:         4,
					Sender:              "client",
					Receiver:            "server",
					Data:                []byte("of data"),
					HashSoFar:           "ab5d0a124669670d01e67af4a018d6e7",
					Final:               true,
					StartOfConversation: true,
					Label:               "test-label",
				},
			},
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			output := testFlowWriterOutput{}
			writer := NewFlowWriter(&output, test.flowHeaders, test.chunkSize)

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
