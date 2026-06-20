package base

import (
	"bytes"
	"fmt"

	recordpb "github.com/ivknv/netpb/pkg/api/record/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// Safe bet for maximum gRPC message size limit (1 MB)
const flowMaxFragmentSize int = 1024 * 1024

// High-level client for recording invidividual flows within a conversation.
// Implements an [io.Writer]-like interface.
type FlowRecorderClient struct {
	stream recordpb.RecordService_RecordFlowClient
	buf bytes.Buffer
}

// Write data to the internal buffer. When the buffer size exceeds a certain
// limit or [FlowRecorderClient.Flush] is called, it will be sent to the
// server to be recorded.
//
// On success, returns the number of written bytes.
//
// Possible error codes:
//   - [ErrSessionNotFound] if the session is not active.
//   - gRPC errors otherwise.
func (client *FlowRecorderClient) Write(buf []byte) (int, error) {
	client.buf.Write(buf)

	var err error
	if client.buf.Len() >= flowMaxFragmentSize {
		err = client.Flush()
	}

	return len(buf), err
}

// Send all buffered data to the server to be recorded.
//
// Possible error codes:
//   - [ErrSessionNotFound] if the session is not active.
//   - gRPC errors otherwise.
func (client *FlowRecorderClient) Flush() error {
	for client.buf.Len() > 0 {
		fragment := client.buf.Next(flowMaxFragmentSize)
		err := client.stream.Send(&recordpb.RecordFlowCommand{
			Command: &recordpb.RecordFlowCommand_Record{
				Record: &recordpb.RecordChunkCommand{
					Chunk: fragment,
				},
			},
		})

		if err != nil {
			if st, ok := status.FromError(err); ok {
				if st.Code() == codes.NotFound {
					return fmt.Errorf("%w: %v", ErrSessionNotFound, err)
				}
			}

			return err
		}
	}

	client.buf.Reset()

	return nil
}

// End the flow. If some data is still buffered, [FlowRecorderClient.Flush] will
// be called first. After that, the underlying stream is closed.
//
// Possible error codes:
//   - [ErrSessionNotFound] if the session is not active.
//   - gRPC errors otherwise.
func (client *FlowRecorderClient) Close() error {
	defer client.stream.CloseSend()

	if client.buf.Len() > 0 {
		if err := client.Flush(); err != nil {
			return err
		}
	}

	_, err := client.stream.CloseAndRecv()
	return err
}
