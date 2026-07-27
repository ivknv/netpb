package loopback

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"runtime/debug"
	"slices"
	"sync"

	"github.com/ivknv/netpb/pkg/client"
	"github.com/ivknv/netpb/pkg/database"
	"github.com/ivknv/netpb/pkg/types"
)

// A netpb replay agent implementation that uses an existing pre-recorded
// playbook and sends chunks matching the configured agent roles to the replay
// server. Chunks received from the replay server are compared against the
// input chunks. This agent is designed primarily for testing netpb's replay
// capabilities. Input chunks are all the chunks from the pre-recorded
// playbook, not just the ones matching the agent roles.
type LoopbackReplayAgent struct {
	sessionCtx context.Context
	cancel     context.CancelCauseFunc

	mutex sync.Mutex
	wg    sync.WaitGroup

	replayClient *client.ReplayClient
	streams      map[types.StreamID]*streamReplayHandle

	sessionID types.ReplaySessionID
	roles     []types.PeerName
}

// Creates a new [LoopbackReplayAgent] instance. The agent will assume the
// specified roles during the replay. It will use the provided replay client
// instance and session ID to interact with the server.
//
// Roles parameter is the list of roles the agent will assume and act on behalf
// of. This affects how the agent determines which chunk must be sent or
// received and compared from the server instead.
//
// After construction, the replay can be stepped through one chunk at a time
// using [LoopbackReplayAgent.Step]. After the replay is done,
// [LoopbackReplayAgent] must be finalized using [LoopbackReplayAgent.Close].
func NewLoopbackReplayAgent(
	replayClient *client.ReplayClient,
	sessionID types.ReplaySessionID,
	roles []types.PeerName,
) *LoopbackReplayAgent {
	sessionCtx, cancel := context.WithCancelCause(context.Background())

	return &LoopbackReplayAgent{
		sessionCtx:   sessionCtx,
		cancel:       cancel,
		replayClient: replayClient,
		streams:      make(map[types.StreamID]*streamReplayHandle),
		sessionID:    sessionID,
		roles:        roles,
	}
}

// Steps one chunk through the replay session. Message direction is determined by
// comparing the [database.Chunk.Sender]/[database.Chunk.Receiver] fields
// against the configured agent roles. ctx can be used to canceling the step.
//
// Note: canceling ctx will also cancel whole session's context, which may
// break the replay session if it's continued afterwards.
//
// Some of the chunk fields are unused (such as the hash) and cannot be fully
// validated. It is presumed that input data is valid and consistent.
//
// If successful, returns nothing. If an error is returned, the session must be
// canceled and closed.
//
// Possible error codes:
//   - [base.ErrMismatch] when a chunk mismatch is detected.
//   - [base.ErrSessionNotFound] when the replay session is not active.
//   - [ErrAmbiguousDirection] when message direction is ambiguous because of
//     misconfigured agent roles (sender and seceiver fields both match
//     configured agent roles).
//   - [ErrNoAgentRoleMatched] when neither chunk's sender nor receiver fields
//     match any of configured agent roles.
//   - [ErrChunkInconsistency] when an inconsistency is detected in the input
//     chunk (e.g. unexpected value of [database.Chunk.MessageNumber]),
//     this means the chunk is invalid. Only some inconsistencies are detected
//     and reported.
//   - [base.ErrSession] in other cases.
func (agent *LoopbackReplayAgent) Step(ctx context.Context, chunk database.Chunk) error {
	stream := agent.getOrMakeStream(chunk.StreamID)

	select {
	case stream.inputCh <- chunk:
	case <-agent.sessionCtx.Done():
	case <-ctx.Done():
		agent.cancel(context.Cause(ctx))
		return ctx.Err()
	}

	select {
	case <-stream.ackCh:
	case <-agent.sessionCtx.Done():
	case <-ctx.Done():
		agent.cancel(context.Cause(ctx))
		return ctx.Err()
	}

	if agent.sessionCtx.Err() != nil {
		return context.Cause(agent.sessionCtx)
	}

	return nil
}

// Cancels internal context, blocks until all remaining streams terminate.
func (agent *LoopbackReplayAgent) Close() {
	agent.cancel(nil)
	agent.wg.Wait()
}

type streamReplayHandle struct {
	id      types.StreamID
	agent   *LoopbackReplayAgent
	inputCh chan database.Chunk
	ackCh   chan struct{}
}

func (agent *LoopbackReplayAgent) getOrMakeStream(streamID types.StreamID) *streamReplayHandle {
	agent.mutex.Lock()
	defer agent.mutex.Unlock()

	stream, ok := agent.streams[streamID]
	if !ok {
		stream = &streamReplayHandle{
			id:      streamID,
			agent:   agent,
			inputCh: make(chan database.Chunk),
			ackCh:   make(chan struct{}),
		}

		agent.streams[streamID] = stream
		agent.wg.Go(stream.mainloop)
	}

	return stream
}

func (agent *LoopbackReplayAgent) deleteStream(streamID types.StreamID) {
	agent.mutex.Lock()
	defer agent.mutex.Unlock()

	delete(agent.streams, streamID)
}

func (c *streamReplayHandle) mainloop() {
	defer func() {
		if r := recover(); r != nil {
			c.agent.cancel(fmt.Errorf("panic: %v\n%s", r, debug.Stack()))
		}
	}()

	defer close(c.ackCh)

	var streamClient *client.StreamReplayClient
	defer func() {
		if streamClient != nil {
			_ = streamClient.Close()
		}
	}()

	cancel := func(chunk *database.Chunk, err error) {
		c.agent.cancel(
			fmt.Errorf(
				"LoopbackReplayAgent (SequenceNumber=%d): %w",
				chunk.SequenceNumber,
				err,
			),
		)
	}

	for {
		select {
		case <-c.agent.sessionCtx.Done():
			return
		case chunk := <-c.inputCh:
			direction := messageDirectionNone
			var agentRole types.AgentRole
			var serverRole types.ServerRole

			if slices.Contains(c.agent.roles, types.PeerName(chunk.Sender)) {
				direction |= messageDirectionSend
				agentRole = types.AgentRole(chunk.Sender)
				serverRole = types.ServerRole(chunk.Receiver)
			}

			if slices.Contains(c.agent.roles, types.PeerName(chunk.Receiver)) {
				if direction != messageDirectionNone {
					cancel(&chunk, ErrAmbiguousDirection)
					return
				}

				direction |= messageDirectionRecv
				agentRole = types.AgentRole(chunk.Receiver)
				serverRole = types.ServerRole(chunk.Sender)
			}

			if direction == messageDirectionNone {
				cancel(&chunk, ErrNoAgentRoleMatched)
				return
			}

			if streamClient == nil {
				if chunk.MsgNumber != 0 {
					cancel(&chunk, ErrChunkInconsistency)
					return
				}

				streamClient = c.agent.replayClient.ReplayStream(
					c.agent.sessionCtx,
					c.agent.sessionID,
					agentRole,
					serverRole,
				)
			}

			switch direction {
			case messageDirectionSend:
				if _, err := streamClient.Write([]byte(chunk.Data)); err != nil {
					cancel(&chunk, err)
					return
				}

				if chunk.EndOfMessage {
					if err := streamClient.FinalizeWrite(); err != nil {
						cancel(&chunk, err)
						return
					}
				}
			case messageDirectionRecv:
				buf := make([]byte, len(chunk.Data))
				offset := 0

				for offset < len(buf) {
					n, err := streamClient.Read(buf[offset:])
					offset += n

					if err != nil && err != io.EOF {
						cancel(&chunk, err)
						return
					}

					if err == io.EOF {
						break
					}
				}

				if !bytes.Equal(buf[:offset], []byte(chunk.Data)) {
					cancel(&chunk, fmt.Errorf("%w: received chunk doesn't match", client.ErrMismatch))
					return
				}

				if chunk.EndOfMessage {
					if err := streamClient.FinalizeRead(); err != nil {
						cancel(&chunk, err)
						return
					}
				}
			}

			isDone := chunk.EndOfStream
			if isDone {
				// Delete the stream early on to avoid a potential
				// deadlock in [LoopbackReplayAgent.Step]. This can only
				// happen when input chunks are invalid (same stream
				// started multiple times).
				c.agent.deleteStream(c.id)
			}

			select {
			case c.ackCh <- struct{}{}:
			case <-c.agent.sessionCtx.Done():
				return
			}

			if isDone {
				return
			}
		}
	}
}

type messageDirection uint

const (
	messageDirectionNone messageDirection = 0
	messageDirectionSend messageDirection = 1
	messageDirectionRecv messageDirection = 2
)
