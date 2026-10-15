package record

import (
	"context"

	"github.com/ivknv/netpb/pkg/types"
)

// RecordClient is a high-level client for recording playbooks.
type RecordClient interface {
	// StartSession starts a new record session using the provided config.
	// playbookName specifies the output playbook name that will be created.
	// chunkSize specifies the chunk size that will be used during recording.
	// All recorded data will be broken down into chunks of this size (in
	// bytes).
	//
	// Passed context can be used to cancel the request.
	//
	// The session key must uniquely identify the session. If the session with the
	// specified key already exists, the method will fail with ErrRecordSessionExists.
	//
	// Possible errors:
	//   - ErrRecordSessionExists if the session already exists.
	//   - ErrInvalidPlaybookName if the config specified an invalid playbook filename.
	//   - ErrCannotCreatePlaybook if the playbook cannot be created.
	//   - Context errors.
	StartSession(
		ctx context.Context,
		sessionKey types.RecordSessionKey,
		playbookName types.PlaybookName,
		chunkSize int,
	) error

	// SavePlaybook ends and saves the recorded session. Passed context can be
	// used to cancel the request.
	//
	// Possible errors:
	//   - ErrRecordSessionNotFound if the recording session is not found.
	//   - ErrRecordUnfinishedConversations if there are unfinished conversations.
	//   - Context errors.
	SavePlaybook(ctx context.Context, sessionKey types.RecordSessionKey) error

	// CancelSession cancels the recorded session and discard any recorded data.
	// Passed context can be used to cancel the request.
	//
	// Possible errors:
	//   - ErrRecordSessionNotFound if the recording session is not found.
	//   - Context errors.
	CancelSession(ctx context.Context, sessionKey types.RecordSessionKey) error

	// StartNewConversation begins recording a new conversation. Passed context
	// can be used to cancel the request.
	//
	// On success, returns the ID of a newly started conversation.
	//
	// Possible error codes:
	//   - ErrRecordSessionNotFound if the recording session is not found.
	//   - Context errors.
	StartNewConversation(ctx context.Context, sessionKey types.RecordSessionKey) (types.ConversationID, error)

	// DiscardConversation discards a previously started conversation if it's
	// empty. Passed context can be used to cancel the request.
	//
	// Possible error codes:
	//   - ErrRecordSessionNotFound if the recording session is not found.
	//   - ErrRecordConversationNotFound if the conversation is not found.
	//   - ErrRecordConversationNotEmpty if the conversation was not empty.
	//   - Context errors.
	DiscardConversation(
		ctx context.Context,
		sessionKey types.RecordSessionKey,
		conversationID types.ConversationID,
	) error

	// RecordMessage begins recording a new message within the stream
	// identified by the sessionID, conversationID and stream's slot number.
	// Message's direction and flags are specified by [RecordMessageParams].
	// Passed context will be used by the returned [MessageRecorderClient].
	//
	// Possible error codes:
	//   - ErrRecordSessionNotFound if the recording session is not found.
	//   - ErrRecordConversationNotFound if the conversation is not found.
	//   - ErrRecordConversationFinalized if the conversation has already been finalized.
	//   - ErrRecordUnfinishedMessage if there was a previous unfinished message.
	//   - ErrRecordUnfinishedStreams if there were other unfinished streams (when
	//     [RecordMessageParams.EndOfConversation] is set to true).
	//
	// It's possible that the underlying operation is deferred, in which case
	// the error may be returned by one of [MessageRecorderClient] methods.
	//
	// Returns a [MessageRecorderClient] instance, it uses the passed context.
	RecordMessage(
		ctx context.Context,
		sessionKey types.RecordSessionKey,
		conversationID types.ConversationID,
		slot types.Slot,
		params RecordMessageParams,
	) (MessageRecorderClient, error)
}

// RecordMessageParams groups together parameters for [RecordClient.RecordMessage].
type RecordMessageParams struct {
	Sender            types.Sender   // Message's sender peer's name
	Receiver          types.Receiver // Message's receiver peer's name
	EndOfStream       bool           // Flag that indicates end of stream if set
	EndOfConversation bool           // Flag that indicates end of conversation if set
}

// High-level client for recording an individual message within a stream.
// Implements an [io.WriteCloser]-like interface.
type MessageRecorderClient interface {
	// Write records the message data. On success, returns the number of
	// written bytes.
	//
	// Possible error codes:
	//   - ErrRecordSessionNotFound if the recording session is not found.
	//   - ErrRecordConversationNotFound if the conversation is not found.
	//   - ErrRecordConversationFinalized if the conversation has already been finalized.
	//   - ErrRecordUnfinishedMessage if there was a previous unfinished message.
	//   - ErrRecordUnfinishedStreams if there were other unfinished streams (when
	//     [RecordMessageParams.EndOfConversation] is set to true).
	//   - Context errors.
	Write(buf []byte) (int, error)

	// Close ends the message. After the remaining data is fully sent, the
	// message writer is closed.
	//
	// Possible error codes:
	//   - ErrRecordSessionNotFound if the recording session is not found.
	//   - ErrRecordConversationNotFound if the conversation is not found.
	//   - ErrRecordConversationFinalized if the conversation has already been finalized.
	//   - ErrRecordUnfinishedMessage if there was a previous unfinished message.
	//   - ErrRecordUnfinishedStreams if there were other unfinished streams (when
	//     [RecordMessageParams.EndOfConversation] is set to true).
	Close() error
}
