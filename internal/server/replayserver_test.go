package server

import (
	"context"
	"io"
	"os"
	"path/filepath"
	"testing"

	replaypb "github.com/ivknv/netpb/pkg/api/replay/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/local"
	"google.golang.org/grpc/status"
)

func setupReplayClient(t *testing.T, addr string) replaypb.ReplayServiceClient {
	t.Helper()

	conn, err := grpc.NewClient(addr, grpc.WithTransportCredentials(local.NewCredentials()))
	if err != nil {
		t.Fatalf("grpc.NewClient(): %v", err)
	}

	t.Cleanup(func() {
		_ = conn.Close()
	})

	return replaypb.NewReplayServiceClient(conn)
}

func copyTestSessionDB(t *testing.T, dstDir string) {
	t.Helper()

	src := "test-session.db"
	dst := filepath.Join(dstDir, src)

	data, err := os.ReadFile(src)
	if err != nil {
		t.Fatalf("os.ReadFile(%q): %v", src, err)
	}
	if err := os.WriteFile(dst, data, 0644); err != nil {
		t.Fatalf("os.WriteFile(%q): %v", dst, err)
	}
}

func TestReplayServerMode(t *testing.T) {
	tmpDir := t.TempDir()
	copyTestSessionDB(t, tmpDir)

	addr := setupTestServer(t, tmpDir)
	client := setupReplayClient(t, addr)

	ctx := context.Background()

	startResp, err := client.Start(ctx, &replaypb.StartRequest{
		SessionName: "test-session.db",
	})
	if err != nil {
		t.Fatalf("Start(): %v", err)
	}

	t.Cleanup(func() {
		_, _ = client.Cancel(ctx, &replaypb.CancelRequest{SessionId: startResp.SessionId})
	})

	for ci, conv := range testConversations {
		stream, err := client.ReplayConversation(ctx)
		if err != nil {
			t.Fatalf("conversation %d: ReplayConversation(): %v", ci+1, err)
		}

		err = stream.Send(&replaypb.ReplayCommand{
			Command: &replaypb.ReplayCommand_Headers{
				Headers: &replaypb.HeadersCommand{
					SessionId:  startResp.SessionId,
					ClientRole: "client",
					ServerRole: "server",
				},
			},
		})
		if err != nil {
			t.Fatalf("conversation %d: send headers: %v", ci+1, err)
		}

		_, err = stream.Recv()
		if err != nil {
			t.Fatalf("conversation %d: send headers: %v", ci+1, err)
		}

		err = stream.Send(&replaypb.ReplayCommand{
			Command: &replaypb.ReplayCommand_SendFlow{
				SendFlow: &replaypb.SendFlowCommand{},
			},
		})
		if err != nil {
			t.Fatalf("conversation %d: send send-flow: %v", ci+1, err)
		}

		resp, err := stream.Recv()
		if err != nil {
			t.Fatalf("conversation %d: recv: %v", ci+1, err)
		}
		if resp.NextFlowDirection != replaypb.FlowDirection_FLOW_DIRECTION_SEND {
			t.Fatalf("conversation %d: expected next_flow_direction=FLOW_DIRECTION_SEND", ci+1)
		}

		err = stream.Send(&replaypb.ReplayCommand{
			Command: &replaypb.ReplayCommand_SendChunk{
				SendChunk: &replaypb.SendFlowChunkCommand{
					Chunk: []byte(conv.flows[0].data),
					Eof:   true,
				},
			},
		})
		if err != nil {
			t.Fatalf("conversation %d: send data: %v", ci+1, err)
		}

		resp, err = stream.Recv()
		if err != nil {
			t.Fatalf("conversation %d: recv: %v", ci+1, err)
		}
		if resp.NextFlowDirection != replaypb.FlowDirection_FLOW_DIRECTION_RECV {
			t.Fatalf("conversation %d: expected next_flow_direction=FLOW_DIRECTION_RECV", ci+1)
		}

		var recvData []byte
		for {
			resp, err := stream.Recv()
			if err == io.EOF {
				break
			}

			if err != nil {
				t.Fatalf("conversation %d: recv response: %v", ci+1, err)
			}

			if resp.NextFlowDirection != 0 {
				t.Errorf("conversation %d: expected next_flow_direction!=0", ci+1)
			}

			recvData = append(recvData, resp.Chunk...)
		}

		if string(recvData) != conv.flows[1].data {
			t.Errorf("conversation %d: response data mismatch: %s vs %s", ci+1, string(recvData), conv.flows[1].data)
		}
	}

	_, err = client.End(ctx, &replaypb.EndRequest{SessionId: startResp.SessionId})
	if err != nil {
		t.Fatalf("End(): %v", err)
	}
}

func TestReplayClientMode(t *testing.T) {
	tmpDir := t.TempDir()
	copyTestSessionDB(t, tmpDir)

	addr := setupTestServer(t, tmpDir)
	client := setupReplayClient(t, addr)

	ctx := context.Background()

	startResp, err := client.Start(ctx, &replaypb.StartRequest{
		SessionName: "test-session.db",
	})
	if err != nil {
		t.Fatalf("Start(): %v", err)
	}

	t.Cleanup(func() {
		_, _ = client.Cancel(ctx, &replaypb.CancelRequest{SessionId: startResp.SessionId})
	})

	ci := 0
	for {
		stream, err := client.ReplayConversation(ctx)
		if err != nil {
			t.Fatalf("ReplayConversation(): %v", err)
		}

		err = stream.Send(&replaypb.ReplayCommand{
			Command: &replaypb.ReplayCommand_Headers{
				Headers: &replaypb.HeadersCommand{
					SessionId:  startResp.SessionId,
					ClientRole: "server",
					ServerRole: "client",
				},
			},
		})
		if err != nil {
			t.Fatalf("send headers: %v", err)
		}

		_, err = stream.Recv()
		if err != nil {
			t.Fatalf("send headers: %v", err)
		}

		err = stream.Send(&replaypb.ReplayCommand{
			Command: &replaypb.ReplayCommand_ReceiveFlow{
				ReceiveFlow: &replaypb.ReceiveFlowCommand{},
			},
		})
		if err != nil {
			t.Fatalf("send receive-flow: %v", err)
		}

		resp, err := stream.Recv()
		if err != nil {
			if st, ok := status.FromError(err); ok && st.Code() == codes.NotFound {
				if ci != len(testConversations) {
					t.Fatalf(
						"unexpected NotFound after processing %d of %d conversations",
						ci,
						len(testConversations),
					)
				}
				break
			}

			t.Fatalf("conversation %d: Recv(): %v", ci+1, err)
		}

		if resp.NextFlowDirection != replaypb.FlowDirection_FLOW_DIRECTION_RECV {
			t.Fatalf("conversation %d: expected next_flow_direction=FLOW_DIRECTION_RECV", ci+1)
		}

		if ci >= len(testConversations) {
			t.Fatalf("Replay was supposed to end but it didn't")
		}

		var recvReqData []byte
		for {
			recvReqData = append(recvReqData, resp.Chunk...)
			if resp.Eof {
				break
			}

			resp, err = stream.Recv()
			if err != nil {
				t.Fatalf("conversation %d: recv request data: %v", ci+1, err)
			}

			if resp.NextFlowDirection != 0 {
				t.Errorf("conversation %d: expected next_flow_direction!=0", ci+1)
			}

		}

		if string(recvReqData) != testConversations[ci].flows[0].data {
			t.Errorf("conversation %d: request data mismatch", ci+1)
		}

		resp, err = stream.Recv()
		if err != nil {
			t.Fatalf("conversation %d: recv: %v", ci+1, err)
		}
		if resp.NextFlowDirection != replaypb.FlowDirection_FLOW_DIRECTION_SEND {
			t.Fatalf("conversation %d: expected next_flow_direction=FLOW_DIRECTION_SEND after recv flow", ci+1)
		}

		err = stream.Send(&replaypb.ReplayCommand{
			Command: &replaypb.ReplayCommand_SendChunk{
				SendChunk: &replaypb.SendFlowChunkCommand{
					Chunk: []byte(testConversations[ci].flows[1].data),
					Eof:   true,
				},
			},
		})
		if err != nil {
			t.Fatalf("conversation %d: send response: %v", ci+1, err)
		}

		_, err = stream.Recv()
		if err != io.EOF {
			t.Fatalf("conversation %d: expected EOF after conversation end, got: %v", ci+1, err)
		}

		ci++
	}

	_, endErr := client.End(ctx, &replaypb.EndRequest{SessionId: startResp.SessionId})
	if endErr != nil {
		t.Fatalf("End(): %v", endErr)
	}
}
