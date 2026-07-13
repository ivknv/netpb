package record

import (
	"bytes"
	"strings"
	"testing"

	"github.com/ivknv/netpb/internal/hasher"
	"github.com/ivknv/netpb/pkg/database"
)

type testMessageWriterOutput struct {
	chunks             []database.Chunk
	lastSequenceNumber int64
}

func (o *testMessageWriterOutput) WriteChunk(chunk database.Chunk) error {
	chunk.SequenceNumber = o.lastSequenceNumber + 1
	chunk.Data = bytes.Clone(chunk.Data)
	chunk.HashSoFar = strings.Clone(chunk.HashSoFar)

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
					Data:           []byte("some chu"),
					HashSoFar:      "bd76fd71749004a019f37ce663ac66f1",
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
					Data:           []byte("nk of da"),
					HashSoFar:      "b9a135da406a8d9f0237ada65ad07824",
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
					Data:           []byte("taanothe"),
					HashSoFar:      "f43ba800f8ccfccc4a9f8cee9a802b7b",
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
					Data:           []byte("r chunk "),
					HashSoFar:      "45fc851383e04ae361f5d783d7544071",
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
					Data:           []byte("of data"),
					HashSoFar:      "21b3787f381df0629b37dec62321ed05",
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
					Data:           []byte("example "),
					HashSoFar:      "1b9f4dcb5e4473ddfc9033c3d82b98fb",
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
					Data:           []byte("data1234"),
					HashSoFar:      "11fd36aee43d8333005a7c5873c576a3",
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
					Data:           []byte("more dat"),
					HashSoFar:      "56be27c6a2fdeae3841b411d15cf58d9",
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
					Data:           []byte("a"),
					HashSoFar:      "ba95eb6708c306944bef670b9d833975",
					EndOfMessage:   true,
					MsgNumber:      0,
				},
			},
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			output := testMessageWriterOutput{}
			hasher := hasher.NewChunkHasher()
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
