package record

import "errors"

var (
	ErrConflict                = errors.New("resource already in use")
	ErrUnfinishedFlow          = errors.New("previous flow was left unfinished")
	ErrUnfinishedConversations = errors.New("there are unfinished conversations")
	ErrFlowIsFinalized         = errors.New("flow is already finalized")
	ErrConversationIsFinalized = errors.New("conversation is already finalized")
)

// Returns true if err is associated with [RecordSession].
func IsRecordError(err error) bool {
	return errors.Is(err, ErrConflict) ||
		errors.Is(err, ErrUnfinishedFlow) ||
		errors.Is(err, ErrUnfinishedConversations) ||
		errors.Is(err, ErrFlowIsFinalized) ||
		errors.Is(err, ErrConversationIsFinalized)
}
