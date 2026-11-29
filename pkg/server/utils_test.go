//nolint:noctx
package server

import (
	"context"
	"log/slog"
	"net"
	"net/http"
	"os"
	"testing"

	"github.com/ivknv/netpb/pkg/playbookstore"
	httpserver "github.com/ivknv/netpb/pkg/server/http"
	"github.com/ivknv/netpb/pkg/sessionstore"
	"github.com/ivknv/netpb/pkg/types"
	"github.com/lmittmann/tint"
)

func setupTestServer(t *testing.T, playbookStore playbookstore.PlaybookStore, tmpDir string) http.Transport {
	t.Helper()

	logger := slog.New(
		tint.NewHandler(
			os.Stdout,
			&tint.Options{Level: slog.LevelError, AddSource: true},
		),
	)

	sessionStore := sessionstore.NewSessionStore()
	server := httpserver.NewServer(playbookStore, sessionStore, logger)

	socket, err := os.CreateTemp("", "netpb-test-server-*.sock")
	if err != nil {
		t.Fatalf("Could not create a UNIX socket at %v: %v", socket.Name(), err)
	}

	if err := socket.Close(); err != nil {
		t.Fatalf("socket.Close(): %v", err)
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
