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
				StreamID:  1,
				MsgID:     1,
				Sender:    "client",
				Receiver:  "server",
				MsgNumber: 0,
			},
			chunkSize:     8,
			chunksToWrite: []string{"some chunk of data", "another chunk of data"},
			expectedChunks: []database.Chunk{
				{
					SequenceNumber: 1,
					StreamID:       1,
					MsgID:          1,
					ChunkNumber:    0,
					Sender:         "client",
					Receiver:       "server",
					Data:           "some chu",
					HashSoFar:      "9f54aafbf54744f1f22d0396ab00f885",
					EndOfMessage:   false,
					MsgNumber:      0,
				},
				{
					SequenceNumber: 2,
					StreamID:       1,
					MsgID:          1,
					ChunkNumber:    1,
					Sender:         "client",
					Receiver:       "server",
					Data:           "nk of da",
					HashSoFar:      "3aa4cfd5f59801e566af35311b04f6a0",
					EndOfMessage:   false,
					MsgNumber:      0,
				},
				{
					SequenceNumber: 3,
					StreamID:       1,
					MsgID:          1,
					ChunkNumber:    2,
					Sender:         "client",
					Receiver:       "server",
					Data:           "taanothe",
					HashSoFar:      "29f334e652713e690d7bf2ba0724397e",
					EndOfMessage:   false,
					MsgNumber:      0,
				},
				{
					SequenceNumber: 4,
					StreamID:       1,
					MsgID:          1,
					ChunkNumber:    3,
					Sender:         "client",
					Receiver:       "server",
					Data:           "r chunk ",
					HashSoFar:      "b7b09b879d3d829cd637cebb1b3ed542",
					EndOfMessage:   false,
					MsgNumber:      0,
				},
				{
					SequenceNumber: 5,
					StreamID:       1,
					MsgID:          1,
					ChunkNumber:    4,
					Sender:         "client",
					Receiver:       "server",
					Data:           "of data",
					HashSoFar:      "77d7d12899a755c93958f6d236fefbbc",
					EndOfMessage:   true,
					MsgNumber:      0,
				},
			},
		},
		{
			name: "Test 2",
			msgHeaders: MessageHeaders{
				StreamID:  1,
				MsgID:     1,
				Sender:    "server",
				Receiver:  "client",
				MsgNumber: 0,
			},
			chunkSize:     8,
			chunksToWrite: []string{"example data", "1234", "more data"},
			expectedChunks: []database.Chunk{
				{
					SequenceNumber: 1,
					StreamID:       1,
					MsgID:          1,
					ChunkNumber:    0,
					Sender:         "server",
					Receiver:       "client",
					Data:           "example ",
					HashSoFar:      "cb2ed251334ed9e6e1ff53764620a32a",
					EndOfMessage:   false,
					MsgNumber:      0,
				},
				{
					SequenceNumber: 2,
					StreamID:       1,
					MsgID:          1,
					ChunkNumber:    1,
					Sender:         "server",
					Receiver:       "client",
					Data:           "data1234",
					HashSoFar:      "18aa8cd2a13a2cbba3b002f6a5033c9f",
					EndOfMessage:   false,
					MsgNumber:      0,
				},
				{
					SequenceNumber: 3,
					StreamID:       1,
					MsgID:          1,
					ChunkNumber:    2,
					Sender:         "server",
					Receiver:       "client",
					Data:           "more dat",
					HashSoFar:      "c0a91779699f79ee57b3e4cdc21cdcb9",
					EndOfMessage:   false,
					MsgNumber:      0,
				},
				{
					SequenceNumber: 4,
					StreamID:       1,
					MsgID:          1,
					ChunkNumber:    3,
					Sender:         "server",
					Receiver:       "client",
					Data:           "a",
					HashSoFar:      "de7bb5177d5e37b2bfd3488998aec470",
					EndOfMessage:   true,
					MsgNumber:      0,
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
