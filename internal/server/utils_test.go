package server

import (
	"context"
	"log/slog"
	"net"
	"net/http"
	"os"
	"testing"

	"github.com/ivknv/netpb/internal/common"
	config "github.com/ivknv/netpb/internal/server/config"
	httpserver "github.com/ivknv/netpb/internal/server/http"
	"github.com/ivknv/netpb/pkg/database"
	"github.com/ivknv/netpb/pkg/types"
	"github.com/lmittmann/tint"
)

func createSessionDB(dsn string, chunkSize int, chunks []database.Chunk) error {
	ctx := context.Background()

	db, err := database.OpenPlaybook(ctx, dsn, chunkSize, true)
	if err != nil {
		return err
	}
	defer func() { _ = db.Close() }()

	tx, err := db.Begin()
	if err != nil {
		return err
	}

	for _, chunk := range chunks {
		if err := tx.AddChunk(ctx, chunk); err != nil {
			_ = tx.Rollback()
			return err
		}
	}

	return tx.Commit()
}

type streamKey struct {
	conversationID types.ConversationID
	slot types.Slot
}

func computeChunkHashes(chunks []database.Chunk) []database.Chunk {
	output := make([]database.Chunk, len(chunks))
	chunkHashers := make(map[streamKey]*common.ChunkHasher)
	convHashers := make(map[types.ConversationID]*common.ConversationHasher)

	for i := range chunks {
		chunk := &chunks[i]

		chunkHasherKey := streamKey{
			conversationID: types.ConversationID(chunk.StreamID),
			slot: chunk.Slot,
		}
		chunkHasher := chunkHashers[chunkHasherKey]
		if chunkHasher == nil {
			chunkHasher = common.NewChunkHasher()
			chunkHashers[chunkHasherKey] = chunkHasher
		}

		convHasher := convHashers[types.ConversationID(chunk.StreamID)]
		if convHasher == nil {
			convHasher = common.NewConversationHasher()
			convHashers[types.ConversationID(chunk.StreamID)] = convHasher
		}

		previousHash := convHasher.HexSum()

		chunkHasher.Write(common.HashableChunk{
			Sender:       chunk.Sender,
			Receiver:     chunk.Receiver,
			Data:         chunk.Data,
			EndOfMessage: chunk.EndOfMessage,
		})

		convHasher.UpdateSlot(chunk.Slot, chunkHasher.HexSum())

		output[i] = *chunk
		output[i].HashSoFar = chunkHasher.HexSum()
		output[i].ConversationHash = convHasher.HexSum()
		output[i].PreviousHash = previousHash
	}

	return output
}

func setupTestServer(t *testing.T, tmpDir string) string {
	t.Helper()

	config := config.ServerConfig{
		PlaybookDirectoryPath: tmpDir,
		Logger: slog.New(
			tint.NewHandler(
				os.Stdout,
				&tint.Options{Level: slog.LevelDebug, AddSource: true},
			),
		),
	}

	server := httpserver.NewServer(config)

	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("net.Listen(): %v", err)
	}

	defer t.Cleanup(func() {
		_ = server.Close()
		_ = listener.Close()
	})

	go func() {
		err := server.Serve(listener)
		if err != nil && err != http.ErrServerClosed {
			t.Errorf("server.Serve(): %v", err)
		}
	}()

	return "http://" + listener.Addr().String()
}

func makeChunk(
	seqNum types.SequenceNumber,
	streamID types.StreamID,
	msgID types.MessageID,
	msgnum int64,
	chunkNumber int64,
	sender types.Sender,
	receiver types.Receiver,
	data string,
	endofmsg bool,
	endOfStream bool,
	endOfConv bool,
) database.Chunk {
	return database.Chunk{
		SequenceNumber:    seqNum,
		StreamID:          streamID,
		MsgID:             msgID,
		ChunkNumber:       chunkNumber,
		Sender:            sender,
		Receiver:          receiver,
		Data:              data,
		EndOfMessage:      endofmsg,
		MsgNumber:         msgnum,
		EndOfStream:       endOfStream,
		EndOfConversation: endOfConv,
	}
}

var (
	testPlaybook1 = computeChunkHashes([]database.Chunk{
		// Stream 1 - message 1: client -> server
		makeChunk(1, 1, 1, 0, 0, "client", "server", "some exa", false, false, false),
		makeChunk(2, 1, 1, 0, 1, "client", "server", "mple dat", false, false, false),
		makeChunk(3, 1, 1, 0, 2, "client", "server", "a over h", false, false, false),
		makeChunk(4, 1, 1, 0, 3, "client", "server", "ere\nsome", false, false, false),
		makeChunk(5, 1, 1, 0, 4, "client", "server", " more da", false, false, false),
		makeChunk(6, 1, 1, 0, 5, "client", "server", "ta", true, false, false),
		// Stream 1 - message 2: server -> client
		makeChunk(7, 1, 2, 1, 0, "server", "client", "atad ero", false, false, false),
		makeChunk(8, 1, 2, 1, 1, "server", "client", "m emos\ne", false, false, false),
		makeChunk(9, 1, 2, 1, 2, "server", "client", "reh revo", false, false, false),
		makeChunk(10, 1, 2, 1, 3, "server", "client", " atad el", false, false, false),
		makeChunk(11, 1, 2, 1, 4, "server", "client", "pmaxe em", false, false, false),
		makeChunk(12, 1, 2, 1, 5, "server", "client", "os", true, true, true),
		// Stream 2 - message 3: client -> server
		makeChunk(13, 2, 3, 0, 0, "client", "server", "some exa", false, false, false),
		makeChunk(14, 2, 3, 0, 1, "client", "server", "mple dat", false, false, false),
		makeChunk(15, 2, 3, 0, 2, "client", "server", "a, excep", false, false, false),
		makeChunk(16, 2, 3, 0, 3, "client", "server", "t it's d", false, false, false),
		makeChunk(17, 2, 3, 0, 4, "client", "server", "ifferent", false, false, false),
		makeChunk(18, 2, 3, 0, 5, "client", "server", " this ti", false, false, false),
		makeChunk(19, 2, 3, 0, 6, "client", "server", "me", true, false, false),
		// Stream 2 - message 4: server -> client
		makeChunk(20, 2, 4, 1, 0, "server", "client", "emit sih", false, false, false),
		makeChunk(21, 2, 4, 1, 1, "server", "client", "t tneref", false, false, false),
		makeChunk(22, 2, 4, 1, 2, "server", "client", "fid s'ti", false, false, false),
		makeChunk(23, 2, 4, 1, 3, "server", "client", " tpecxe ", false, false, false),
		makeChunk(24, 2, 4, 1, 4, "server", "client", ",atad el", false, false, false),
		makeChunk(25, 2, 4, 1, 5, "server", "client", "pmaxe em", false, false, false),
		makeChunk(26, 2, 4, 1, 6, "server", "client", "os", true, true, true),
		// Stream 3 - message 5: client -> server
		makeChunk(27, 3, 5, 0, 0, "client", "server", "reverse ", false, false, false),
		makeChunk(28, 3, 5, 0, 1, "client", "server", "this str", false, false, false),
		makeChunk(29, 3, 5, 0, 2, "client", "server", "ing", true, false, false),
		// Stream 3 - message 6: server -> client
		makeChunk(30, 3, 6, 1, 0, "server", "client", "gnirts s", false, false, false),
		makeChunk(31, 3, 6, 1, 1, "server", "client", "iht esre", false, false, false),
		makeChunk(32, 3, 6, 1, 2, "server", "client", "ver", true, true, true),
	})

	testPlaybook2 = computeChunkHashes([]database.Chunk{
		makeChunk(1, 1, 1, 0, 0, "client", "server", "->123456", true, false, false),
		makeChunk(2, 1, 2, 1, 0, "server", "client", "<-654321", true, false, false),
		makeChunk(3, 1, 3, 2, 0, "client", "server", "->111111", true, false, false),
		makeChunk(4, 1, 4, 3, 0, "server", "client", "<-000000", true, true, true),
		makeChunk(5, 2, 5, 0, 0, "client", "server", "->123456", true, false, false),
		makeChunk(6, 2, 6, 1, 0, "server", "client", "<-654321", true, false, false),
		makeChunk(7, 2, 7, 2, 0, "client", "server", "->222222", true, false, false),
		makeChunk(8, 2, 8, 3, 0, "server", "client", "<-000000", true, true, true),
	})

	testPlaybook3 = computeChunkHashes([]database.Chunk{
		makeChunk(5, 2, 5, 0, 0, "client", "server", "->123456", true, false, false),
		makeChunk(6, 2, 6, 1, 0, "server", "client", "<-654321", true, false, false),
		makeChunk(7, 2, 7, 2, 0, "client", "server", "->222222", true, false, false),
		makeChunk(8, 2, 8, 3, 0, "server", "client", "<-000000", true, true, true),
		makeChunk(1, 1, 1, 0, 0, "client", "server", "->123456", true, false, false),
		makeChunk(2, 1, 2, 1, 0, "server", "client", "<-654321", true, false, false),
		makeChunk(3, 1, 3, 2, 0, "client", "server", "->111111", true, false, false),
		makeChunk(4, 1, 4, 3, 0, "server", "client", "<-000000", true, true, true),
	})

	testPlaybook4 = computeChunkHashes([]database.Chunk{
		makeChunk(1, 1, 1, 0, 0, "client", "server", "->1", true, false, false),
		makeChunk(2, 2, 2, 0, 0, "client", "server", "->1", true, false, false),
		makeChunk(3, 1, 3, 1, 0, "server", "client", "<-2", true, false, false),
		makeChunk(4, 2, 4, 1, 0, "server", "client", "<-2", true, false, false),
		makeChunk(5, 1, 5, 2, 0, "client", "server", "->3", true, false, false),
		makeChunk(6, 2, 6, 2, 0, "client", "server", "->3", true, false, false),
		makeChunk(7, 1, 7, 3, 0, "server", "client", "<-4", true, false, false),
		makeChunk(8, 2, 8, 3, 0, "server", "client", "<-4", true, false, false),
		makeChunk(9, 1, 9, 4, 0, "client", "server", "->5", true, false, false),
		makeChunk(10, 2, 10, 4, 0, "client", "server", "->50", true, false, false),
		makeChunk(11, 1, 11, 5, 0, "client", "server", "->6", true, false, false),
		makeChunk(12, 2, 12, 5, 0, "client", "server", "->60", true, false, false),
		makeChunk(13, 1, 13, 6, 0, "server", "client", "<-7", true, true, true),
		makeChunk(14, 2, 14, 6, 0, "server", "client", "<-70", true, true, true),
	})

	testPlaybook5 = computeChunkHashes([]database.Chunk{
		makeChunk(1, 1, 1, 0, 0, "client", "server", "->1", true, false, false),
		makeChunk(2, 2, 2, 0, 0, "client", "server", "->1", true, false, false),
		makeChunk(3, 1, 3, 1, 0, "server", "client", "<-2", true, false, false),
		makeChunk(4, 2, 4, 1, 0, "server", "client", "<-2", true, false, false),
		makeChunk(5, 1, 5, 2, 0, "client", "server", "<-3", true, false, false),
		makeChunk(6, 2, 6, 2, 0, "server", "client", "->3", true, false, false),
		makeChunk(7, 1, 7, 3, 0, "server", "client", "<-4", true, false, false),
		makeChunk(8, 2, 8, 3, 0, "server", "client", "<-4", true, false, false),
		makeChunk(9, 1, 9, 4, 0, "client", "server", "->5", true, false, false),
		makeChunk(10, 2, 10, 4, 0, "client", "server", "->50", true, false, false),
		makeChunk(11, 1, 11, 5, 0, "client", "server", "->6", true, false, false),
		makeChunk(12, 2, 12, 5, 0, "client", "server", "->60", true, false, false),
		makeChunk(13, 1, 13, 6, 0, "server", "client", "<-7", true, true, true),
		makeChunk(14, 2, 14, 6, 0, "server", "client", "<-70", true, true, true),
	})
)
