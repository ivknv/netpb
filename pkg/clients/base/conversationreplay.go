package base

import (
	"bytes"
	"errors"
	"fmt"
	"io"

	replaypb "github.com/ivknv/netpb/pkg/api/replay/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// Safe bet for maximum gRPC message size limit (1 MB)
const replayMaxFragmentSize int = 1024 * 1024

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
// either send- or receive-flow is started,
// [ConversationReplayClient.Direction] must be explicitly checked before
// deciding whether to send or to receive data.
//
// If any error occurs throughout the conversation, it should be considered
// failed and must be abandoned. [ConversationReplayClient.Close] should be
// called after the client is no longer needed.
type ConversationReplayClient struct {
	direction FlowDirection
	stream    replaypb.ReplayService_ReplayConversationClient
	readBuf   bytes.Buffer
	writeBuf  bytes.Buffer
}

// Get the current expected flow direction for the conversation.
// See [FlowDirection] and its possible values for more info.
func (client *ConversationReplayClient) Direction() FlowDirection {
	if client.readBuf.Len() > 0 {
		return FlowDirectionRecv
	} else if client.writeBuf.Len() > 0 {
		return FlowDirectionSend
	}

	return client.direction
}

// Write data into an internal buffer and send it to the replay server.
// Buffered data is automatically sent when it exceeds a certain size limit.
// The exact value of this limit should not be assumed but it is below typical
// default gRPC message size limit. [ConversationReplayClient.Flush] can be
// called to send all buffered data to the server on demand and/or end the
// current send-flow.
//
// Before sending data, caller must ensure that
// [ConversationReplayClient.Direction] has [FlowDirectionSend] bit set.
//
// Possible error codes:
//   - [ErrUnexpectedSend] when [ConversationReplayClient.Direction] doesn't
//    have [FlowDirectionSend] bit.
//   - [ErrMismatch] sent chunks did not match the server's expectation.
//   - gRPC errors otherwise.
func (client *ConversationReplayClient) Write(buf []byte) (int, error) {
	if client.direction & FlowDirectionSend != FlowDirectionSend || client.readBuf.Len() > 0 {
		return 0, ErrUnexpectedSend
	}

	client.writeBuf.Write(buf)

	var err error
	if client.writeBuf.Len() >= replayMaxFragmentSize {
		err = client.Flush(false)
	}

	return len(buf), err
}

// Send any buffered data to the server that was previously accumulated by
// [ConversationReplayClient.Write]. If eof is true, the current send-flow will
// be terminated, even if the buffer is empty.
//
// Before calling this method, caller must ensure that
// [ConversationReplayClient.Direction] has [FlowDirectionSend] bit set.
//
// Possible error codes:
//   - [ErrUnexpectedSend] when [ConversationReplayClient.Direction] doesn't
//    have [FlowDirectionSend] bit.
//   - [ErrMismatch] sent chunks did not match the server's expectation.
//   - gRPC errors otherwise.
func (client *ConversationReplayClient) Flush(eof bool) error {
	if client.readBuf.Len() > 0 {
		return ErrUnexpectedSend
	}

	for {
		if client.direction & FlowDirectionSend != FlowDirectionSend {
			return ErrUnexpectedSend
		}

		fragment := client.writeBuf.Next(replayMaxFragmentSize)
		isFinalFragment := eof && client.writeBuf.Len() == 0

		if len(fragment) > 0 || isFinalFragment {
			err := client.send(fragment, isFinalFragment)
			if err != nil {
				return err
			}
		}

		if client.writeBuf.Len() == 0 {
			break
		}
	}

	client.writeBuf.Reset()

	return nil
}

// Receive data from the server. Server response is buffered, any time the
// buffer is consumed by this method, new response is queried to populate the
// buffer.
//
// If [ConversationReplayClient.Direction] does not have [FlowDirectionRecv]
// bit set, will return [io.EOF].
//
// Possible error codes:
//   - [io.EOF] when there's nothing to receive.
//   - gRPC errors otherwise.
func (client *ConversationReplayClient) Read(buf []byte) (int, error) {
	n := 0

	if client.writeBuf.Len() > 0 {
		return n, ErrUnexpectedRecv
	}

	for n < len(buf) {
		readCount, err := client.readBuf.Read(buf[n:])
		n += readCount

		if err == io.EOF || client.readBuf.Len() == 0 {
			// We want to call recv() for 2 reasons here:
			// 1) to populate the buffer
			// 2) to update the direction, even when buffer read did not return io.EOF

			fragment, recvErr := client.recv()
			if errors.Is(recvErr, ErrUnexpectedRecv) {
				// Return io.EOF only if we previously got it
				return n, err
			} else if recvErr != nil {
				return n, recvErr
			}

			client.readBuf.Write(fragment)
		} else if err != nil {
			return n, err
		}
	}

	if client.readBuf.Len() == 0 {
		client.readBuf.Reset()
	}

	return n, nil
}

// Close the conversation stream. If a gRPC error occurs, it's returned with no
// changes (although there should never be any errors in practice). It is safe
// to call this method multiple times.
func (client *ConversationReplayClient) Close() error {
	return client.stream.CloseSend()
}

func (client *ConversationReplayClient) send(buf []byte, eof bool) error {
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
			if st, ok := status.FromError(err); ok {
				if st.Code() == codes.FailedPrecondition {
					return fmt.Errorf("%w: %v", ErrMismatch, err)
				}
			}
			return err
		}

		if resp.NextFlowDirection != replaypb.FlowDirection_FLOW_DIRECTION_SEND {
			return ErrUnexpectedSend
		}

		client.direction = FlowDirectionSend
	}

	if client.direction & FlowDirectionSend != FlowDirectionSend {
		return ErrUnexpectedSend
	}

	err := client.stream.Send(&replaypb.ReplayCommand{
		Command: &replaypb.ReplayCommand_SendChunk{
			SendChunk: &replaypb.SendFlowChunkCommand{
				Chunk: buf,
				Eof:   eof,
			},
		},
	})
	if err != nil {
		if st, ok := status.FromError(err); ok {
			if st.Code() == codes.FailedPrecondition {
				return fmt.Errorf("%w: %v", ErrMismatch, err)
			}
		}
		return err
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
// Possible error codes:
//   - [ErrUnexpectedRecv] when [ConversationReplayClient.Direction] doesn't
//    have [FlowDirectionRecv] bit.
//   - [io.EOF] when there's nothing to receive. This can happen
//    [ConversationReplayClient.Direction] is [FlowDirectionEither] and there
//    are no conversations with receive-flows for specified roles.
//   - gRPC errors otherwise.
func (client *ConversationReplayClient) recv() ([]byte, error) {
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
			if st, ok := status.FromError(err); ok {
				if st.Code() == codes.NotFound {
					client.direction = FlowDirectionNone

					return nil, io.EOF
				}
			}
			return nil, err
		}

		if resp.NextFlowDirection != replaypb.FlowDirection_FLOW_DIRECTION_RECV {
			return nil, ErrUnexpectedRecv
		}

		client.direction = FlowDirectionRecv
	}

	if client.direction & FlowDirectionRecv != FlowDirectionRecv {
		return nil, ErrUnexpectedRecv
	}

	resp, err := client.stream.Recv()
	if errors.Is(err, io.EOF) {
		client.direction = FlowDirectionNone

		// This scenario should not occur in practice, it's likely a server bug.
		// For simplicity, report it as a mismatch, that is technically correct.
		return nil, ErrMismatch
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

func (client *ConversationReplayClient) updateDirection() error {
	resp, err := client.stream.Recv()
	if errors.Is(err, io.EOF) {
		client.direction = FlowDirectionNone
		return nil
	} else if err != nil {
		if st, ok := status.FromError(err); ok {
			if st.Code() == codes.FailedPrecondition {
				return fmt.Errorf("%w: %v", ErrMismatch, err)
			}
		}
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
