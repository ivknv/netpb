package record

import (
	"errors"
	"fmt"

	commonapi "github.com/ivknv/netpb/pkg/api/openapi/common"
)

var (
	// ErrConversationNotFound means requested conversation does not exist.
	ErrConversationNotFound = errors.New("conversation not found")

	// ErrSessionExists means the requested recording session could not be
	// started because it's already active.
	ErrSessionExists = errors.New("recording session already exists")

	// ErrSessionNotFound means requested recording session does not exist.
	ErrSessionNotFound = errors.New("recording session not found")

	// ErrConflict means the requested resource is already in use and is not available.
	ErrConflict = errors.New("resource is already in use")

	// ErrUnfinishedMessage means there's an unfinished message.
	ErrUnfinishedMessage = errors.New("previous message was left unfinished")

	// ErrUnfinishedConversations means there are unfinished conversations in
	// the recording session.
	ErrUnfinishedConversations = errors.New("there are unfinished conversations")

	// ErrUnfinishedStreams means there are unfinished streams in a recorded
	// conversation.
	ErrUnfinishedStreams = errors.New("there are unfinished streams")

	// ErrStreamFinalized means the streams has already been finalized and
	// cannot be appended to.
	ErrStreamFinalized = errors.New("stream is already finalized")

	// ErrConversationFinalized means the conversation has already been
	// finalized and cannot be appended to.
	ErrConversationFinalized = errors.New("conversation is already finalized")

	// ErrRecordingFailed means the recording session has failed and cannot be
	// continued.
	ErrRecordingFailed = errors.New("recording session failed")

	// ErrInvalidPlaybookFilename means the provided playbook filename was invalid.
	ErrInvalidPlaybookFilename = errors.New("invalid playbook filename")

	// ErrConversationNotEmpty means the operation has failed because the
	// requested conversation was not empty.
	ErrConversationNotEmpty = errors.New("conversation is not empty")

	// ErrCannotCreatePlaybook means the playbook cannot be created due to a
	// conflict.
	ErrCannotCreatePlaybook = errors.New("cannot create playbook")

	// ErrUnknown means the server returned an unknown error code.
	ErrUnknown = errors.New("unknown record session error")
)

// UnexpectedStatusError is an error that is returned when the server returns
// an unexpected status code.
type UnexpectedStatusError struct {
	StatusCode int // Returned HTTP status code
}

func (e UnexpectedStatusError) Error() string {
	return fmt.Sprintf("unexpected status code %v", e.StatusCode)
}

// IsRecordError returns true if the provided error is a recording session
// error and false otherwise.
func IsRecordError(err error) bool {
	if _, ok := errors.AsType[*UnexpectedStatusError](err); ok {
		return true
	}

	return errors.Is(err, ErrSessionExists) ||
		errors.Is(err, ErrSessionNotFound) ||
		errors.Is(err, ErrConversationNotFound) ||
		errors.Is(err, ErrConflict) ||
		errors.Is(err, ErrUnfinishedMessage) ||
		errors.Is(err, ErrUnfinishedConversations) ||
		errors.Is(err, ErrUnfinishedStreams) ||
		errors.Is(err, ErrStreamFinalized) ||
		errors.Is(err, ErrConversationFinalized) ||
		errors.Is(err, ErrRecordingFailed) ||
		errors.Is(err, ErrUnknown) ||
		errors.Is(err, ErrInvalidPlaybookFilename) ||
		errors.Is(err, ErrConversationNotEmpty) ||
		errors.Is(err, ErrCannotCreatePlaybook)
}

func convertErrorObject(errobj *commonapi.Error) error {
	if errobj == nil {
		return nil
	}

	switch errobj.Code {
	case commonapi.ErrSessionNotFound:
		return fmt.Errorf("%w: %v", ErrSessionNotFound, errobj.Message)
	case commonapi.ErrSessionExists:
		return fmt.Errorf("%w: %v", ErrSessionExists, errobj.Message)
	case commonapi.ErrConversationNotFound:
		return fmt.Errorf("%w: %v", ErrConversationNotFound, errobj.Message)
	case commonapi.ErrFailed:
		return fmt.Errorf("%w: %v", ErrRecordingFailed, errobj.Message)
	case commonapi.ErrConflict:
		return fmt.Errorf("%w: %v", ErrConflict, errobj.Message)
	case commonapi.ErrUnfinishedMessage:
		return fmt.Errorf("%w: %v", ErrUnfinishedMessage, errobj.Message)
	case commonapi.ErrUnfinishedConversations:
		return fmt.Errorf("%w: %v", ErrUnfinishedConversations, errobj.Message)
	case commonapi.ErrUnfinishedStreams:
		return fmt.Errorf("%w: %v", ErrUnfinishedStreams, errobj.Message)
	case commonapi.ErrStreamFinalized:
		return fmt.Errorf("%w: %v", ErrStreamFinalized, errobj.Message)
	case commonapi.ErrConversationFinalized:
		return fmt.Errorf("%w: %v", ErrConversationFinalized, errobj.Message)
	case commonapi.ErrInvalidPlaybookFilename:
		return fmt.Errorf("%w: %v", ErrInvalidPlaybookFilename, errobj.Message)
	case commonapi.ErrConversationNotEmpty:
		return fmt.Errorf("%w: %v", ErrConversationNotEmpty, errobj.Message)
	case commonapi.ErrCannotCreatePlaybook:
		return fmt.Errorf("%w: %v", ErrCannotCreatePlaybook, errobj.Message)
	default:
		return fmt.Errorf("%w: %v", ErrUnknown, errobj.Message)
	}
}
