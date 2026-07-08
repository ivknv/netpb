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
	messages := make(map[int64]*xxh3.Hasher128)

	for i := range chunks {
		chunk := &chunks[i]

		if _, ok := messages[chunk.MsgID]; !ok {
			messages[chunk.MsgID] = xxh3.New128()
		}

		h := messages[chunk.MsgID]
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
	msgID int64,
	chunkNumber int64,
	sender string,
	receiver string,
	label string,
	data []byte,
	final bool,
	msgnum int64,
	endOfConv bool,
	info string,
) database.Chunk {
	return database.Chunk{
		SequenceNumber:    seqNum,
		ConversationID:    convID,
		MsgID:            msgID,
		ChunkNumber:       chunkNumber,
		Sender:            sender,
		Receiver:          receiver,
		Data:              data,
		Final:             final,
		MsgNumber:        msgnum,
		EndOfConversation: endOfConv,
		Label:             label,
		Info:              info,
	}
}

var (
	testPlaybook = computeChunkHashes([]database.Chunk{
		// Conversation 1 - message 1: client -> server
		makeChunk(1, 1, 1, 0, "client", "server", "test", []byte("some exa"), false, 0, false, "{}"),
		makeChunk(2, 1, 1, 1, "client", "server", "test", []byte("mple dat"), false, 0, false, ""),
		makeChunk(3, 1, 1, 2, "client", "server", "test", []byte("a over h"), false, 0, false, ""),
		makeChunk(4, 1, 1, 3, "client", "server", "test", []byte("ere\nsome"), false, 0, false, ""),
		makeChunk(5, 1, 1, 4, "client", "server", "test", []byte(" more da"), false, 0, false, ""),
		makeChunk(6, 1, 1, 5, "client", "server", "test", []byte("ta"), true, 0, false, ""),
		// Conversation 1 - message 2: server -> client
		makeChunk(7, 1, 2, 0, "server", "client", "test", []byte("atad ero"), false, 1, false, "{}"),
		makeChunk(8, 1, 2, 1, "server", "client", "test", []byte("m emos\ne"), false, 1, false, ""),
		makeChunk(9, 1, 2, 2, "server", "client", "test", []byte("reh revo"), false, 1, false, ""),
		makeChunk(10, 1, 2, 3, "server", "client", "test", []byte(" atad el"), false, 1, false, ""),
		makeChunk(11, 1, 2, 4, "server", "client", "test", []byte("pmaxe em"), false, 1, false, ""),
		makeChunk(12, 1, 2, 5, "server", "client", "test", []byte("os"), true, 1, true, ""),
		// Conversation 2 - message 3: client -> server
		makeChunk(13, 2, 3, 0, "client", "server", "test", []byte("some exa"), false, 0, false, "{}"),
		makeChunk(14, 2, 3, 1, "client", "server", "test", []byte("mple dat"), false, 0, false, ""),
		makeChunk(15, 2, 3, 2, "client", "server", "test", []byte("a, excep"), false, 0, false, ""),
		makeChunk(16, 2, 3, 3, "client", "server", "test", []byte("t it's d"), false, 0, false, ""),
		makeChunk(17, 2, 3, 4, "client", "server", "test", []byte("ifferent"), false, 0, false, ""),
		makeChunk(18, 2, 3, 5, "client", "server", "test", []byte(" this ti"), false, 0, false, ""),
		makeChunk(19, 2, 3, 6, "client", "server", "test", []byte("me"), true, 0, false, ""),
		// Conversation 2 - message 4: server -> client
		makeChunk(20, 2, 4, 0, "server", "client", "test", []byte("emit sih"), false, 1, false, "{}"),
		makeChunk(21, 2, 4, 1, "server", "client", "test", []byte("t tneref"), false, 1, false, ""),
		makeChunk(22, 2, 4, 2, "server", "client", "test", []byte("fid s'ti"), false, 1, false, ""),
		makeChunk(23, 2, 4, 3, "server", "client", "test", []byte(" tpecxe "), false, 1, false, ""),
		makeChunk(24, 2, 4, 4, "server", "client", "test", []byte(",atad el"), false, 1, false, ""),
		makeChunk(25, 2, 4, 5, "server", "client", "test", []byte("pmaxe em"), false, 1, false, ""),
		makeChunk(26, 2, 4, 6, "server", "client", "test", []byte("os"), true, 1, true, ""),
		// Conversation 3 - message 5: client -> server
		makeChunk(27, 3, 5, 0, "client", "server", "test", []byte("reverse "), false, 0, false, "{}"),
		makeChunk(28, 3, 5, 1, "client", "server", "test", []byte("this str"), false, 0, false, ""),
		makeChunk(29, 3, 5, 2, "client", "server", "test", []byte("ing"), true, 0, false, ""),
		// Conversation 3 - message 6: server -> client
		makeChunk(30, 3, 6, 0, "server", "client", "test", []byte("gnirts s"), false, 1, false, "{}"),
		makeChunk(31, 3, 6, 1, "server", "client", "test", []byte("iht esre"), false, 1, false, ""),
		makeChunk(32, 3, 6, 2, "server", "client", "test", []byte("ver"), true, 1, true, ""),
	})
)
