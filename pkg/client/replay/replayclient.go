package replay

import (
	"context"
	"time"

	"github.com/ivknv/netpb/pkg/replay"
	"github.com/ivknv/netpb/pkg/types"
)

// ReplayClient is a high-level client for running replay sessions.
type ReplayClient interface {
	// StartSession starts the replay session with parameters specified by the
	// passed config. playbookName specifies the name of the previously
	// recorded playbook that should be replayed. Passed context can be used to
	// cancel the request.
	//
	// The session key must uniquely identify the session. If the session with the
	// specified key already exists, the method will fail with ErrReplaySessionExists.
	//
	// Possible errors:
	//   - ErrReplaySessionExists if the session already exists.
	//   - ErrInvalidPlaybookName if the requested playbook filename is invalid.
	//   - ErrCannotOpenPlaybook if the requested playbook cannot be open.
	//   - Context errors.
	StartSession(
		ctx context.Context,
		sessionKey types.ReplaySessionKey,
		playbookName types.PlaybookName,
		config replay.ReplaySessionConfig,
	) error

	// EndSession ends the replay session. If the replay session is not finished,
	// will fail with an error. Passed context can be used to cancel the request.
	//
	// Possible errors:
	//   - ErrReplaySessionNotFound if the replay session does not exist.
	//   - ErrReplayNotDone if the replay session is not done yet.
	//   - Context errors.
	EndSession(ctx context.Context, sessionKey types.ReplaySessionKey) error

	// DeleteSession cancels and deletes the replay session. Passed context
	// can be used to cancel the request.
	//
	// Possible errors:
	//   - ErrReplaySessionNotFound if the replay session is not found.
	//   - Context errors.
	DeleteSession(ctx context.Context, sessionKey types.ReplaySessionKey) error

	// FailSession fails the replay session with an explanation. Passed context
	// can be used to cancel the request. The explanation string must be under
	// 32 KiB, otherwise it may be truncated.
	//
	// Possible errors:
	//   - ErrReplaySessionNotFound if the replay session is not found.
	//   - Context errors.
	FailSession(ctx context.Context, sessionKey types.ReplaySessionKey, explanation string) error

	// ReplayConversation starts a conversation replay. agentRole and serverRole
	// specify roles of the agent (client) and server respectively. For example, if
	// the [ReplayClient] acts on behalf of an HTTP client it's role could be
	// "http-client", while the serverRole would be "http-server". The values of
	// these parameters can be arbitrary, but they must correspond to sender
	// and receiver values present in the replayed session database. Passed
	// context can be used to cancel the request.
	//
	// Possible errors:
	//   - ErrReplaySessionNotFound if the replay session is not found.
	//   - ErrReplayDone if the replay session is already done.
	//   - Context errors.
	//
	// Returns the ID of a newly started conversation replay on success.
	ReplayConversation(
		ctx context.Context,
		sessionKey types.ReplaySessionKey,
		agentRole types.AgentRole,
		serverRole types.ServerRole,
	) (types.ConversationReplayID, error)

	// WriteMessage creates a [MessageReplayWriterClient] instance, that can be
	// written into. sessionID, replayID and stream's slot number are used to
	// identify what stream the message is part of. Additional parameters are
	// specified by [WriteMessageParams].
	//
	// Possible error codes:
	//   - ErrReplayStalled if the replay session stalls while waiting for the next chunk.
	//   - ErrReplaySessionNotFound if replay session is not found.
	//   - ErrReplayConversationNotFound if the conversation replay is not found.
	//   - Context errors.
	//
	// It's possible that the underlying operation is deferred, in which case
	// the error may be returned by one of [MessageReplayWriterClient] methods.
	//
	// Provided context will be used by the returned [MessageReplayWriterClient].
	WriteMessage(
		ctx context.Context,
		sessionKey types.ReplaySessionKey,
		replayID types.ConversationReplayID,
		slot types.Slot,
		params WriteMessageParams,
	) (MessageReplayWriterClient, error)

	// ReadMessage creates a [MessageReplayReaderClient] instance, that can be
	// read from. sessionID, replayID and stream's slot number are used to
	// identify what stream the message is part of. For explanation of queryDelay,
	// see [replay.ReplaySessionConfig.QueryDelay].
	//
	// Possible errors:
	//   - ChunkMismatchError if the there was no message to read (unexpected receive).
	//   - ErrReplayStalled if the replay session stalls while waiting for the next chunk.
	//   - ErrReplaySessionNotFound if the replay session is not found.
	//   - ErrReplayConversationNotFound if the conversation replay is not found.
	//   - Context errors.
	//
	// It's possible that the underlying operation is deferred, in which case
	// the error may be returned by one of [MessageReplayReaderClient] methods.
	//
	// Provided context will be used by the returned [MessageReplayReaderClient].
	ReadMessage(
		ctx context.Context,
		sessionKey types.ReplaySessionKey,
		replayID types.ConversationReplayID,
		slot types.Slot,
		queryDelay *time.Duration,
	) (MessageReplayReaderClient, error)
}

// WriteMessageParams groups parameters for [ReplayClient.WriteMessage].
type WriteMessageParams struct {
	EndOfStream       bool           // If set, marks the message as end of stream
	EndOfConversation bool           // If set, marks the message as end of conversation
	QueryDelay        *time.Duration // See [ReplaySessionConfig.QueryDelay]
}

// MessageReplayWriterClient is an implementation of [io.WriteCloser] that
// allows writing a message within a replay session.
type MessageReplayWriterClient interface {
	// Write writes data into an internal buffer and send it to the replay server.
	//
	// Possible error codes:
	//   - ChunkMismatchError if sent chunks did not match the server's expectation.
	//   - ErrReplayStalled if the replay session stalls while waiting for the next chunk.
	//   - ErrReplaySessionNotFound if replay session is not found.
	//   - ErrReplayConversationNotFound if the conversation replay is not found.
	//   - Context errors.
	Write(buf []byte) (int, error)

	// Close ends the current outgoing message and wait for the server's response.
	//
	// Possible error codes:
	//   - ChunkMismatchError if sent chunks did not match the server's expectation.
	//   - ErrReplayStalled if the replay session stalls while waiting for the next chunk.
	//   - ErrReplaySessionNotFound if replay session is not found.
	//   - ErrReplayConversationNotFound if the conversation replay is not found.
	Close() error

	// EndOfStream returns true if the message marks end of the stream.
	EndOfStream() bool

	// EndOfConversation returns true if the message marks end of the
	// conversation.
	EndOfConversation() bool
}

// MessageReplayReaderClient implements [io.ReadCloser] interface for reading
// message replay.
type MessageReplayReaderClient interface {
	// Read receives data from the server. Server response is buffered, any time the
	// buffer is consumed by this method, new response is queried to populate the
	// buffer.
	//
	// Possible errors:
	//   - [io.EOF] when there's nothing to receive.
	//   - ChunkMismatchError if the there was no message to read (unexpected receive).
	//   - ErrReplayStalled if the replay session stalls while waiting for the next chunk.
	//   - ErrReplaySessionNotFound if the replay session is not found.
	//   - ErrReplayConversationNotFound if the conversation replay is not found.
	//   - Context errors.
	Read(buf []byte) (int, error)

	// Close closes the current incoming message's request body. This method
	// must be used to cleanly wait for the server to finish handling the request
	// after fully reading the message.
	//
	// If the message data was not fully read, returns [io.ErrUnexpectedEOF].
	Close() error

	// CheckEOF safely checks if the client has fully read the message without
	// consuming the data or otherwise affecting the replay in any way.
	//
	// This method is intended primarily for testing purposes, it should not be
	// needed for normal uses.
	//
	// Note that there is no practical reason to call this method after
	// [MessageReplayReaderClient.Read] has already returned [io.EOF] or the stream replay
	// has been closed.
	//
	// If the current message has been fully read, returns [io.EOF]. Otherwise,
	// returns nil.
	//
	// Possible errors:
	//   - [io.EOF] if the current message has been fully read.
	//   - ErrReplaySessionNotFound if the replay session is not found.
	//   - ErrReplayConversationNotFound if the conversation does not exist.
	//   - ErrReplayStreamNotFound if the stream does not exist.
	//   - Context errors.
	CheckEOF() error

	// EndOfStream returns true if the current/last read message marks end of the
	// stream.
	EndOfStream() bool

	// EndOfConversation returns true if the current/last read message marks end of
	// the conversation.
	EndOfConversation() bool
}
