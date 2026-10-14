package server

import (
	"context"
	"log/slog"
	"net"
	"net/http"
	"os"
	"testing"

	config "github.com/ivknv/netpb/internal/server/config"
	httpserver "github.com/ivknv/netpb/internal/server/http"
	"github.com/ivknv/netpb/internal/sessionstore"
	"github.com/ivknv/netpb/pkg/database"
	"github.com/ivknv/netpb/pkg/types"
	"github.com/lmittmann/tint"
)

func createSessionDB(dsn string, chunkSize int, chunks []types.Chunk) error {
	ctx := context.Background()

	db, err := database.OpenPlaybook(ctx, dsn, chunkSize, true, false)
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

func setupTestServer(t *testing.T, tmpDir string) http.Transport {
	t.Helper()

	config := config.ServerConfig{
		PlaybookDirectoryPath: tmpDir,
		Logger: slog.New(
			tint.NewHandler(
				os.Stdout,
				&tint.Options{Level: slog.LevelError, AddSource: true},
			),
		),
	}

	sessionStore := sessionstore.NewSessionStore()
	server := httpserver.NewServer(sessionStore, config)

	socket, err := os.CreateTemp("", "netpb-test-server-*.sock")
	if err != nil {
		t.Fatalf("Could not create a UNIX socket at %v: %v", socket.Name(), err)
	}
	if err := os.Remove(socket.Name()); err != nil {
		t.Fatalf("os.Remove: %v", err)
	}

	listener, err := net.Listen("unix", socket.Name())
	if err != nil {
		t.Fatalf("net.Listen(): %v", err)
	}

	t.Cleanup(func() {
		_ = server.Close()
		_ = listener.Close()
		_ = sessionStore.Close()

		_ = socket.Close()
		_ = os.Remove(socket.Name())
	})

	go func() {
		err := server.Serve(listener)
		if err != nil && err != http.ErrServerClosed {
			t.Errorf("server.Serve(): %v", err)
		}
	}()

	return http.Transport{
		DialContext: func(ctx context.Context, network, addr string) (net.Conn, error) {
			dialer := net.Dialer{}
			return dialer.DialContext(ctx, "unix", socket.Name())
		},
	}
}

func getMaxPlaybookChunkSize(playbook []types.Chunk) int {
	var chunkSize int

	for i := range playbook {
		chunkSize = max(chunkSize, len(playbook[i].Data))
	}

	return chunkSize
}
