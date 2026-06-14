package base

import (
	"errors"
	"io"

	replaypb "github.com/ivknv/netpb/pkg/api/replay/v1"
)

// Represents flow direction (from client's perspective) expected by the replay server.
// Direction can be checked as bit masks. Multiple directions can be allowed at
// the same time (at the beginning of the conversation).
type FlowDirection uint

const (
	// Neither send nor receive are allowed (set when the conversation is over)
	FlowDirectionNone FlowDirection = 0

	// Server expects the client to send data
	FlowDirectionSend FlowDirection = 1

	// Server expects the client to receive data
	FlowDirectionRecv FlowDirection = 2

	// Either send or receive directions are allowed
	FlowDirectionEither FlowDirection = FlowDirectionSend | FlowDirectionRecv
)

// High-level client for running conversation replays. Data can be sent or
// received using this client. When this client is just created,
// [ConversationReplayClient.Direction] is [FlowDirectionEither]. But after
// [ConversationReplayClient.Send] or [ConversationReplayClient.Recv] are
// called, [ConversationReplayClient.Direction] must be explicitly checked
// before deciding whether to send or to receive data.
//
// If any error occurs throughout the conversation, it should be considered
// failed and must be abandoned.
type ConversationReplayClient struct {
	direction FlowDirection
	stream    replaypb.ReplayService_ReplayConversationClient
}

// Get the current expected flow direction for the conversation.
// See [FlowDirection] and its possible values for more info.
func (client *ConversationReplayClient) Direction() FlowDirection {
	return client.direction
}

// Send data contained in buf to the server. If this is the final chunk of the
// flow, eof should be set to true. It's also acceptable to send an empty buffer
// with eof=true separately.
//
// Before sending data, client must ensure that
// [ConversationReplayClient.Direction] has [FlowDirectionSend] bit set.
//
// It should be noted, that there's usually a limit for maximum gRPC message
// size. The exact number can vary but it's usually around 4 MB by default.
// If the data inside buf exceeds 1 MB limit, it will be automatically broken
// down into smaller fragments.
//
// If the request fails, gRPC error is returned without any changes.
func (client *ConversationReplayClient) Send(buf []byte, eof bool) error {
	if client.direction & FlowDirectionEither == FlowDirectionEither {
		err := client.stream.Send(&replaypb.ReplayCommand{
			Command: &replaypb.ReplayCommand_SendFlow{
				SendFlow: &replaypb.SendFlowCommand{},
			},
		})
		if err != nil {
			return err
		}

		resp, err := client.stream.Recv()
		if err != nil {
			return err
		}

		if resp.NextFlowDirection != replaypb.FlowDirection_FLOW_DIRECTION_SEND {
			return errors.New("ConversationReplayClient.Send(): replay server rejected Send()")
		}

		client.direction = FlowDirectionSend
	}

	if client.direction & FlowDirectionSend != FlowDirectionSend {
		return errors.New("ConversationReplayClient.Send(): unexpected Send() call")
	}

	// Safe bet for maximum gRPC message size limit (1 MB)
	const maxFragmentSize int = 1024 * 1024

	for {
		fragment := buf[:min(maxFragmentSize, len(buf))]
		buf = buf[len(fragment):]
		isFinalFragment := len(buf) == 0

		err := client.stream.Send(&replaypb.ReplayCommand{
			Command: &replaypb.ReplayCommand_SendChunk{
				SendChunk: &replaypb.SendFlowChunkCommand{
					Chunk: fragment,
					Eof:   eof && isFinalFragment,
				},
			},
		})
		if err != nil {
			return err
		}

		if isFinalFragment {
			break
		}
	}

	if eof {
		if err := client.updateDirection(); err != nil {
			return err
		}
	}

	return nil
}

// Receive data from the server.
//
// Before receiving data, client must ensure that
// [ConversationReplayClient.Direction] has [FlowDirectionRecv] bit set.
//
// Received data is returned as a slice. They are generally small in size
// (e.g. 8 KB), but exact size should not be assumed.
//
// If the request fails, gRPC error is returned without any changes.
func (client *ConversationReplayClient) Recv() ([]byte, error) {
	if client.direction & FlowDirectionEither == FlowDirectionEither {
		err := client.stream.Send(&replaypb.ReplayCommand{
			Command: &replaypb.ReplayCommand_ReceiveFlow{
				ReceiveFlow: &replaypb.ReceiveFlowCommand{},
			},
		})
		if err != nil {
			return nil, err
		}

		resp, err := client.stream.Recv()
		if err != nil {
			return nil, err
		}

		if resp.NextFlowDirection != replaypb.FlowDirection_FLOW_DIRECTION_RECV {
			return nil, errors.New("ConversationReplayClient.Recv(): replay server rejected Recv()")
		}

		client.direction = FlowDirectionRecv
	}

	if client.direction & FlowDirectionRecv != FlowDirectionRecv {
		return nil, errors.New("ConversationReplayClient.Recv(): unexpected Recv() call")
	}

	resp, err := client.stream.Recv()
	if errors.Is(err, io.EOF) {
		client.direction = FlowDirectionNone

		return nil, io.EOF
	} else if err != nil {
		return nil, err
	}

	if resp.Eof {
		if err := client.updateDirection(); err != nil {
			return nil, err
		}
	}

	return resp.Chunk, nil
}

// Close the conversation stream. If a gRPC error occurs, it's returned with no
// changes (although there should never be any errors in practice). It is safe
// to call this method multiple times.
func (client *ConversationReplayClient) Close() error {
	return client.stream.CloseSend()
}

func (client *ConversationReplayClient) updateDirection() error {
	resp, err := client.stream.Recv()
	if errors.Is(err, io.EOF) {
		client.direction = FlowDirectionNone
		return nil
	} else if err != nil {
		return err
	}

	switch resp.NextFlowDirection {
	case replaypb.FlowDirection_FLOW_DIRECTION_SEND:
		client.direction = FlowDirectionSend
	case replaypb.FlowDirection_FLOW_DIRECTION_RECV:
		client.direction = FlowDirectionRecv
	default:
		client.direction = FlowDirectionNone
	}

	return nil
}
