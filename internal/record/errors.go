package record

import "errors"

var (
	ErrConflict                = errors.New("resource is already in use")
	ErrUnfinishedMessage       = errors.New("previous message was left unfinished")
	ErrUnfinishedConversations = errors.New("there are unfinished conversations")
	ErrUnfinishedStreams       = errors.New("there are unfinished streams")
	ErrStreamFinalized         = errors.New("stream is already finalized")
	ErrConversationFinalized   = errors.New("conversation is already finalized")
	ErrConversationNotEmpty    = errors.New("conversation is not empty")

	// ErrCannotCreatePlaybook is returned when a new playbook ([RecordOutput])
	// cannot be created.
	ErrCannotCreatePlaybook = errors.New("cannot create a new playbook")
)

// Returns true if err is associated with [RecordSession], false otherwise.
func IsRecordError(err error) bool {
	return errors.Is(err, ErrConflict) ||
		errors.Is(err, ErrUnfinishedMessage) ||
		errors.Is(err, ErrUnfinishedConversations) ||
		errors.Is(err, ErrUnfinishedStreams) ||
		errors.Is(err, ErrStreamFinalized) ||
		errors.Is(err, ErrConversationFinalized) ||
		errors.Is(err, ErrConversationNotEmpty)
}
