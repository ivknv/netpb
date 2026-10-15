package record

import "errors"

var (
	// ErrRecordConversationNotFound means requested conversation does not exist.
	ErrRecordConversationNotFound = errors.New("conversation not found")

	// ErrRecordStreamExists means the operation failed because the requested stream
	// already exists.
	ErrRecordStreamExists = errors.New("stream already exists")

	// ErrRecordUnfinishedMessage means there's an unfinished message.
	ErrRecordUnfinishedMessage = errors.New("previous message was left unfinished")

	// ErrRecordUnfinishedConversations means there are unfinished conversations in
	// the recording session.
	ErrRecordUnfinishedConversations = errors.New("there are unfinished conversations")

	// ErrRecordUnfinishedStreams means there are unfinished streams in a recorded
	// conversation.
	ErrRecordUnfinishedStreams = errors.New("there are unfinished streams")

	// ErrRecordStreamFinalized means the streams has already been finalized and
	// cannot be appended to.
	ErrRecordStreamFinalized = errors.New("stream is already finalized")

	// ErrRecordConversationFinalized means the conversation has already been
	// finalized and cannot be appended to.
	ErrRecordConversationFinalized = errors.New("conversation is already finalized")

	// ErrRecordConversationNotEmpty means the operation has failed because the
	// requested conversation was not empty.
	ErrRecordConversationNotEmpty = errors.New("conversation is not empty")

	// ErrRecordSessionExists means the requested recording session could not
	// be started because it's already active.
	ErrRecordSessionExists = errors.New("recording session already exists")

	// ErrRecordSessionNotFound means requested recording session does not exist.
	ErrRecordSessionNotFound = errors.New("recording session not found")
)
