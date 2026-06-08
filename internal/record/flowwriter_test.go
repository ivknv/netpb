package record

import (
	"bytes"
	"encoding/hex"
	"testing"

	"github.com/ivknv/netpb/internal/database"
)

type testFlowWriterOutput struct {
	chunks             []database.Chunk
	lastSequenceNumber int64
}

func (o *testFlowWriterOutput) WriteChunk(chunk database.Chunk) error {
	chunk.SequenceNumber = o.lastSequenceNumber + 1
	chunk.Data = bytes.Clone(chunk.Data)
	chunk.HashSoFar = bytes.Clone(chunk.HashSoFar)

	o.chunks = append(o.chunks, chunk)
	o.lastSequenceNumber = chunk.SequenceNumber

	return nil
}

func (o *testFlowWriterOutput) Close() error {
	return nil
}

func decodeHex(hexString string) []byte {
	decoded, err := hex.DecodeString(hexString)
	if err != nil {
		panic(err)
	}

	return decoded
}

func TestChunkWriter(t *testing.T) {
	tests := []struct {
		name           string
		flowHeaders    database.FlowHeaders
		chunkSize      int
		chunksToWrite  []string
		expectedChunks []database.Chunk
	}{
		{
			name: "Test 1",
			flowHeaders: database.FlowHeaders{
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
					HashSoFar:           decodeHex("223195634a70889222a35181a1451a4b"),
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
					HashSoFar:           decodeHex("6692783c12adf0b88dd7f9633ebfc346"),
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
					HashSoFar:           decodeHex("a3757c7a0bcc6e2b30537456530c9559"),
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
					HashSoFar:           decodeHex("16152f21120807fcb2eadcbd8f6c0b9a"),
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
					HashSoFar:           decodeHex("ab5d0a124669670d01e67af4a018d6e7"),
					Final:               true,
					StartOfConversation: true,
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
