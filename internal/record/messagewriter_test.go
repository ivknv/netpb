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
				Slot:      123,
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
					Slot:           123,
					MsgID:          1,
					ChunkNumber:    0,
					Sender:         "client",
					Receiver:       "server",
					Data:           "some chu",
					HashSoFar:      "67b8486b71a65a7e28fa1ec7c2e5cc7b",
					EndOfMessage:   false,
					MsgNumber:      0,
				},
				{
					SequenceNumber: 2,
					StreamID:       1,
					Slot:           123,
					MsgID:          1,
					ChunkNumber:    1,
					Sender:         "client",
					Receiver:       "server",
					Data:           "nk of da",
					HashSoFar:      "56869bfd613bd6288b8878f6fd983a43",
					EndOfMessage:   false,
					MsgNumber:      0,
				},
				{
					SequenceNumber: 3,
					StreamID:       1,
					Slot:           123,
					MsgID:          1,
					ChunkNumber:    2,
					Sender:         "client",
					Receiver:       "server",
					Data:           "taanothe",
					HashSoFar:      "33aa53866ddb10075fd41e1d70ca3eda",
					EndOfMessage:   false,
					MsgNumber:      0,
				},
				{
					SequenceNumber: 4,
					StreamID:       1,
					Slot:           123,
					MsgID:          1,
					ChunkNumber:    3,
					Sender:         "client",
					Receiver:       "server",
					Data:           "r chunk ",
					HashSoFar:      "75231424ade5cf0a0bf01ed7da0fbb33",
					EndOfMessage:   false,
					MsgNumber:      0,
				},
				{
					SequenceNumber: 5,
					StreamID:       1,
					Slot:           123,
					MsgID:          1,
					ChunkNumber:    4,
					Sender:         "client",
					Receiver:       "server",
					Data:           "of data",
					HashSoFar:      "8cf92afa2d968f2c98b8304342d3f4cd",
					EndOfMessage:   true,
					MsgNumber:      0,
				},
			},
		},
		{
			name: "Test 2",
			msgHeaders: MessageHeaders{
				StreamID:  1,
				Slot:      456,
				MsgID:     1,
				Sender:    "server",
				Receiver:  "client",
				MsgNumber: 3,
			},
			chunkSize:     8,
			chunksToWrite: []string{"example data", "1234", "more data"},
			expectedChunks: []database.Chunk{
				{
					SequenceNumber: 1,
					StreamID:       1,
					Slot:           456,
					MsgID:          1,
					ChunkNumber:    0,
					Sender:         "server",
					Receiver:       "client",
					Data:           "example ",
					HashSoFar:      "84d9f916b54c6a7fab4c429c4f5814e9",
					EndOfMessage:   false,
					MsgNumber:      3,
				},
				{
					SequenceNumber: 2,
					StreamID:       1,
					Slot:           456,
					MsgID:          1,
					ChunkNumber:    1,
					Sender:         "server",
					Receiver:       "client",
					Data:           "data1234",
					HashSoFar:      "3e9b55f89d2a380cb2b5df1ddcfdeee7",
					EndOfMessage:   false,
					MsgNumber:      3,
				},
				{
					SequenceNumber: 3,
					StreamID:       1,
					Slot:           456,
					MsgID:          1,
					ChunkNumber:    2,
					Sender:         "server",
					Receiver:       "client",
					Data:           "more dat",
					HashSoFar:      "ca988b98146c5989c7c70b42c5f886e3",
					EndOfMessage:   false,
					MsgNumber:      3,
				},
				{
					SequenceNumber: 4,
					StreamID:       1,
					Slot:           456,
					MsgID:          1,
					ChunkNumber:    3,
					Sender:         "server",
					Receiver:       "client",
					Data:           "a",
					HashSoFar:      "c42b6654be1db7fb1e84aa3ca8515e33",
					EndOfMessage:   true,
					MsgNumber:      3,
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
