package server

import (
	"context"
	"encoding/hex"
	"log/slog"
	"net"
	"net/http"
	"os"
	"testing"

	config "github.com/ivknv/netpb/internal/server/config"
	httpserver "github.com/ivknv/netpb/internal/server/http"
	"github.com/ivknv/netpb/pkg/database"
	"github.com/lmittmann/tint"
	"github.com/zeebo/xxh3"
)

func createSessionDB(dsn string, chunkSize int, chunks []database.Chunk) error {
	ctx := context.Background()

	db, err := database.OpenChunkDatabase(ctx, dsn, chunkSize, true)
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

func computeChunkHashes(chunks []database.Chunk) []database.Chunk {
	output := make([]database.Chunk, len(chunks))
	flows := make(map[int64]*xxh3.Hasher128)

	for i := range chunks {
		chunk := &chunks[i]

		if _, ok := flows[chunk.FlowID]; !ok {
			flows[chunk.FlowID] = xxh3.New128()
		}

		h := flows[chunk.FlowID]
		_, _ = h.Write(chunk.Data)
		hash := h.Sum128().Bytes()

		output[i] = *chunk
		output[i].HashSoFar = hex.EncodeToString(hash[:])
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

	t.Cleanup(func() {
		_ = server.Shutdown(context.Background())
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
	seqNum int64,
	convID int64,
	flowID int64,
	chunkNumber int64,
	sender string,
	receiver string,
	label string,
	data []byte,
	final bool,
	startOfConv bool,
	endOfConv bool,
	info string,
) database.Chunk {
	return database.Chunk{
		SequenceNumber:      seqNum,
		ConversationID:      convID,
		FlowID:              flowID,
		ChunkNumber:         chunkNumber,
		Sender:              sender,
		Receiver:            receiver,
		Data:                data,
		Final:               final,
		StartOfConversation: startOfConv,
		EndOfConversation:   endOfConv,
		Label:               label,
		Info:                info,
	}
}

var (
	testPlaybook = computeChunkHashes([]database.Chunk{
		// Conversation 1 - flow 1: client -> server
		makeChunk(1, 1, 1, 0, "client", "server", "test", []byte("some exa"), false, true, false, "{}"),
		makeChunk(2, 1, 1, 1, "client", "server", "test", []byte("mple dat"), false, true, false, ""),
		makeChunk(3, 1, 1, 2, "client", "server", "test", []byte("a over h"), false, true, false, ""),
		makeChunk(4, 1, 1, 3, "client", "server", "test", []byte("ere\nsome"), false, true, false, ""),
		makeChunk(5, 1, 1, 4, "client", "server", "test", []byte(" more da"), false, true, false, ""),
		makeChunk(6, 1, 1, 5, "client", "server", "test", []byte("ta"), true, true, false, ""),
		// Conversation 1 - flow 2: server -> client
		makeChunk(7, 1, 2, 0, "server", "client", "test", []byte("atad ero"), false, false, false, "{}"),
		makeChunk(8, 1, 2, 1, "server", "client", "test", []byte("m emos\ne"), false, false, false, ""),
		makeChunk(9, 1, 2, 2, "server", "client", "test", []byte("reh revo"), false, false, false, ""),
		makeChunk(10, 1, 2, 3, "server", "client", "test", []byte(" atad el"), false, false, false, ""),
		makeChunk(11, 1, 2, 4, "server", "client", "test", []byte("pmaxe em"), false, false, false, ""),
		makeChunk(12, 1, 2, 5, "server", "client", "test", []byte("os"), true, false, true, ""),
		// Conversation 2 - flow 3: client -> server
		makeChunk(13, 2, 3, 0, "client", "server", "test", []byte("some exa"), false, true, false, "{}"),
		makeChunk(14, 2, 3, 1, "client", "server", "test", []byte("mple dat"), false, true, false, ""),
		makeChunk(15, 2, 3, 2, "client", "server", "test", []byte("a, excep"), false, true, false, ""),
		makeChunk(16, 2, 3, 3, "client", "server", "test", []byte("t it's d"), false, true, false, ""),
		makeChunk(17, 2, 3, 4, "client", "server", "test", []byte("ifferent"), false, true, false, ""),
		makeChunk(18, 2, 3, 5, "client", "server", "test", []byte(" this ti"), false, true, false, ""),
		makeChunk(19, 2, 3, 6, "client", "server", "test", []byte("me"), true, true, false, ""),
		// Conversation 2 - flow 4: server -> client
		makeChunk(20, 2, 4, 0, "server", "client", "test", []byte("emit sih"), false, false, false, "{}"),
		makeChunk(21, 2, 4, 1, "server", "client", "test", []byte("t tneref"), false, false, false, ""),
		makeChunk(22, 2, 4, 2, "server", "client", "test", []byte("fid s'ti"), false, false, false, ""),
		makeChunk(23, 2, 4, 3, "server", "client", "test", []byte(" tpecxe "), false, false, false, ""),
		makeChunk(24, 2, 4, 4, "server", "client", "test", []byte(",atad el"), false, false, false, ""),
		makeChunk(25, 2, 4, 5, "server", "client", "test", []byte("pmaxe em"), false, false, false, ""),
		makeChunk(26, 2, 4, 6, "server", "client", "test", []byte("os"), true, false, true, ""),
		// Conversation 3 - flow 5: client -> server
		makeChunk(27, 3, 5, 0, "client", "server", "test", []byte("reverse "), false, true, false, "{}"),
		makeChunk(28, 3, 5, 1, "client", "server", "test", []byte("this str"), false, true, false, ""),
		makeChunk(29, 3, 5, 2, "client", "server", "test", []byte("ing"), true, true, false, ""),
		// Conversation 3 - flow 6: server -> client
		makeChunk(30, 3, 6, 0, "server", "client", "test", []byte("gnirts s"), false, false, false, "{}"),
		makeChunk(31, 3, 6, 1, "server", "client", "test", []byte("iht esre"), false, false, false, ""),
		makeChunk(32, 3, 6, 2, "server", "client", "test", []byte("ver"), true, false, true, ""),
	})
)
