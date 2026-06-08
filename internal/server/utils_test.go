package server

import (
	"io"
	"log/slog"
	"net"
	"testing"
)

func setupTestServer(t *testing.T, tmpDir string) string {
	t.Helper()

	config := ServerConfig{
		SessionDirectoryPath: tmpDir,
		Logger:               slog.New(slog.NewTextHandler(io.Discard, nil)),
	}

	server := NewServer(config)

	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("net.Listen(): %v", err)
	}

	t.Cleanup(func() {
		server.Stop()
		_ = listener.Close()
	})

	go func() {
		if err := server.Serve(listener); err != nil {
			t.Errorf("server.Serve(): %v", err)
		}
	}()

	return listener.Addr().String()
}
