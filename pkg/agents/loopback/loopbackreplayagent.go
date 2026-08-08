package loopback

import (
	"context"
	"fmt"
	"io"
	"runtime/debug"
	"slices"
	"sync"

	"github.com/ivknv/netpb/internal/common"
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
	streams      map[int]*streamReplayHandle

	sessionID types.ReplaySessionID
	chunkSize int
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
// Chunk size must be consistent with the database chunks provided later on to
// [LoopbackReplayAgent.Run].
//
// After the replay is done, [LoopbackReplayAgent] must be finalized using
// [LoopbackReplayAgent.Close].
func NewLoopbackReplayAgent(
	replayClient *client.ReplayClient,
	sessionID types.ReplaySessionID,
	chunkSize int,
	roles []types.PeerName,
) *LoopbackReplayAgent {
	sessionCtx, cancel := context.WithCancelCause(context.Background())

	return &LoopbackReplayAgent{
		sessionCtx:   sessionCtx,
		cancel:       cancel,
		replayClient: replayClient,
		streams:      make(map[int]*streamReplayHandle),
		sessionID:    sessionID,
		chunkSize:    chunkSize,
		roles:        roles,
	}
}

// Runs the replay session with the supplied chunks from the database. Message
// direction is determined by comparing the
// [database.Chunk.Sender]/[database.Chunk.Receiver] fields against the
// configured agent roles. ctx can be used for canceling the run.
//
// It is presumed that input data is valid and consistent.
//
// If successful, returns nothing. If an error is returned, the session must be
// canceled and closed.
//
// Possible error codes:
//   - [client.ErrMismatch] when a chunk mismatch is detected.
//   - [client.ErrSessionNotFound] when the replay session is not active.
//   - [ErrAmbiguousDirection] when message direction is ambiguous because of
//     misconfigured agent roles (sender and receiver fields both match
//     configured agent roles).
//   - [ErrNoAgentRoleMatched] when neither chunk's sender nor receiver fields
//     match any of configured agent roles.
//   - [client.ErrSession] in other cases.
func (agent *LoopbackReplayAgent) Run(ctx context.Context, chunks []database.Chunk) error {
	dbChunkStreams := make(map[types.StreamID][]database.Chunk)
	for _, chunk := range chunks {
		dbChunkStreams[chunk.StreamID] = append(dbChunkStreams[chunk.StreamID], chunk)
	}

	mutex := sync.Mutex{}
	chunkMap := make(map[string][]database.Chunk)

	for _, dbChunks := range dbChunkStreams {
		lastHash := ""

		for _, chunk := range dbChunks {
			chunkMap[lastHash] = append(chunkMap[lastHash], chunk)
			lastHash = chunk.HashSoFar
		}
	}

	for i := range len(chunkMap[""]) {
		agent.wg.Go(func() {
			lastHash := ""
			hasher := common.NewChunkHasher()

			for {
				var chunk *database.Chunk

				func() {
					mutex.Lock()
					defer mutex.Unlock()

					candidateChunks := chunkMap[lastHash]
					if len(candidateChunks) == 0 {
						delete(chunkMap, lastHash)
						return
					}

					chunk = &candidateChunks[0]
					candidateChunks = candidateChunks[1:]
					chunkMap[lastHash] = candidateChunks

					if len(candidateChunks) == 0 {
						delete(chunkMap, lastHash)
					}
				}()

				if chunk == nil {
					break
				}

				input := inputChunk{
					HandleID:       i,
					SequenceNumber: chunk.SequenceNumber,
					Sender:         chunk.Sender,
					Receiver:       chunk.Receiver,
					Data:           chunk.Data,
					EndOfMessage:   chunk.EndOfMessage,
					EndOfStream:    chunk.EndOfStream,
				}

				ackedChunk, err := agent.step(ctx, input)
				if err != nil {
					break
				}

				hasher.Write(*ackedChunk)
				lastHash = hasher.HexSum()
			}
		})
	}

	agent.wg.Wait()
	if err := context.Cause(agent.sessionCtx); err != nil {
		return err
	}

	if len(chunkMap) != 0 {
		return fmt.Errorf("%w: not all chunks were sent/received", client.ErrMismatch)
	}

	return nil
}

// Cancels internal context, blocks until all remaining streams terminate.
func (agent *LoopbackReplayAgent) Close() {
	agent.cancel(nil)
	agent.wg.Wait()
}

func (agent *LoopbackReplayAgent) step(ctx context.Context, chunk inputChunk) (*common.HashableChunk, error) {
	stream := agent.getOrMakeStream(chunk.HandleID)

	select {
	case stream.inputCh <- chunk:
	case <-agent.sessionCtx.Done():
	case <-ctx.Done():
		agent.cancel(context.Cause(ctx))
	}

	select {
	case ackedChunk := <-stream.ackCh:
		return &ackedChunk, nil
	case <-agent.sessionCtx.Done():
	case <-ctx.Done():
		agent.cancel(context.Cause(ctx))
	}

	return nil, context.Cause(agent.sessionCtx)
}

type inputChunk struct {
	HandleID       int
	SequenceNumber types.SequenceNumber
	Sender         types.Sender
	Receiver       types.Receiver
	Data           string
	EndOfMessage   bool
	EndOfStream    bool
}

type streamReplayHandle struct {
	id      int
	agent   *LoopbackReplayAgent
	inputCh chan inputChunk
	ackCh   chan common.HashableChunk
}

func (agent *LoopbackReplayAgent) getOrMakeStream(handleID int) *streamReplayHandle {
	agent.mutex.Lock()
	defer agent.mutex.Unlock()

	stream, ok := agent.streams[handleID]
	if !ok {
		stream = &streamReplayHandle{
			id:      handleID,
			agent:   agent,
			inputCh: make(chan inputChunk),
			ackCh:   make(chan common.HashableChunk),
		}

		agent.streams[handleID] = stream
		agent.wg.Go(stream.mainloop)
	}

	return stream
}

func (agent *LoopbackReplayAgent) deleteStream(handleID int) {
	agent.mutex.Lock()
	defer agent.mutex.Unlock()

	delete(agent.streams, handleID)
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

	cancel := func(chunk *inputChunk, err error) {
		c.agent.cancel(
			fmt.Errorf(
				"LoopbackReplayAgent (SequenceNumber=%d): %w",
				chunk.SequenceNumber,
				err,
			),
		)
	}

	chunkSize := c.agent.chunkSize

	for {
		select {
		case <-c.agent.sessionCtx.Done():
			return
		case chunk := <-c.inputCh:
			var ackedChunk common.HashableChunk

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

				ackedChunk = common.HashableChunk{
					Sender:       chunk.Sender,
					Receiver:     chunk.Receiver,
					Data:         chunk.Data,
					EndOfMessage: chunk.EndOfMessage,
				}
			case messageDirectionRecv:
				buf := make([]byte, chunkSize)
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

				if chunk.EndOfMessage {
					if err := streamClient.FinalizeRead(); err != nil {
						cancel(&chunk, err)
						return
					}
				}

				ackedChunk = common.HashableChunk{
					Sender:       chunk.Sender,
					Receiver:     chunk.Receiver,
					Data:         string(buf[:offset]),
					EndOfMessage: chunk.EndOfMessage,
				}
			}

			isDone := chunk.EndOfStream
			if isDone {
				// Delete the stream early on to avoid a potential
				// deadlock in [LoopbackReplayAgent.Run]. This can only
				// happen when input chunks are invalid (same stream
				// started multiple times).
				c.agent.deleteStream(c.id)
			}

			select {
			case c.ackCh <- ackedChunk:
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
