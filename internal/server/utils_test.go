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

type flowData struct {
	sender   string
	receiver string
	start    bool
	data     string
}

type convData struct {
	flows []flowData
}

var (
	testConversations = []convData{
		{
			flows: []flowData{
				{sender: "client", receiver: "server", start: true, data: "some example data over here\nsome more data"},
				{sender: "server", receiver: "client", start: false, data: "atad erom emos\nereh revo atad elpmaxe emos"},
			},
		},
		{
			flows: []flowData{
				{sender: "client", receiver: "server", start: true, data: "some example data, except it's different this time"},
				{sender: "server", receiver: "client", start: false, data: "emit siht tnereffid s'ti tpecxe ,atad elpmaxe emos"},
			},
		},
		{
			flows: []flowData{
				{sender: "client", receiver: "server", start: true, data: "reverse this string"},
				{sender: "server", receiver: "client", start: false, data: "gnirts siht esrever"},
			},
		},
	}
)
