package replay

import (
	"errors"
	"fmt"

	commonapi "github.com/ivknv/netpb/pkg/api/openapi/common"
)

var (
	// ErrChunkMismatch means a mismatch has been encountered during replay.
	ErrChunkMismatch = errors.New("chunk mismatch during replay")

	// ErrConversationNotFound means requested conversation replay does not exist.
	ErrConversationNotFound = errors.New("conversation not found")

	// ErrStreamNotFound means requested stream replay does not exist.
	ErrStreamNotFound = errors.New("stream not found")

	// ErrSessionNotFound means requested replay session does not exist.
	ErrSessionNotFound = errors.New("replay session not found")

	// ErrSessionExists means the requested replay session could not be started
	// because it's already active.
	ErrSessionExists = errors.New("replay session already exists")

	// ErrReplayNotDone means the requested operation cannot be performed
	// because the replay session is not done yet.
	ErrReplayNotDone = errors.New("replay session is not done")

	// ErrReplayDone means the requested operation cannot be performed because
	// the replay session is already done.
	ErrReplayDone = errors.New("replay session is already done")

	// ErrReplayStalled means the replay session has stalled due to lack of
	// progress.
	ErrReplayStalled = errors.New("replay session has stalled")

	// ErrReplayFailed means the replay session has failed.
	ErrReplayFailed = errors.New("replay session failed")

	// ErrReplayCanceled means the replay session has been canceled.
	ErrReplayCanceled = errors.New("replay session was canceled")

	// ErrInvalidPlaybookFilename means the provided playbook filename was invalid.
	ErrInvalidPlaybookFilename = errors.New("invalid playbook filename")

	// ErrCannotOpenPlaybook means the requested playbook cannot be opened for
	// the replay session.
	ErrCannotOpenPlaybook = errors.New("cannot open the playbook")

	// ErrUnknown means the server returned an unknown error code.
	ErrUnknown = errors.New("unknown replay session error")
)

// UnexpectedStatusError is an error that is returned when the server returns
// an unexpected status code.
type UnexpectedStatusError struct {
	StatusCode int // Returned HTTP status code
}

func (e *UnexpectedStatusError) Error() string {
	return fmt.Sprintf("unexpected status code %v", e.StatusCode)
}

// IsReplayError returns true if the provided error is a replay session error
// and false otherwise.
func IsReplayError(err error) bool {
	if _, ok := errors.AsType[*UnexpectedStatusError](err); ok {
		return true
	}

	return errors.Is(err, ErrChunkMismatch) ||
		errors.Is(err, ErrConversationNotFound) ||
		errors.Is(err, ErrStreamNotFound) ||
		errors.Is(err, ErrSessionNotFound) ||
		errors.Is(err, ErrSessionExists) ||
		errors.Is(err, ErrReplayNotDone) ||
		errors.Is(err, ErrReplayDone) ||
		errors.Is(err, ErrReplayStalled) ||
		errors.Is(err, ErrReplayFailed) ||
		errors.Is(err, ErrReplayCanceled) ||
		errors.Is(err, ErrUnknown) ||
		errors.Is(err, ErrInvalidPlaybookFilename) ||
		errors.Is(err, ErrCannotOpenPlaybook)
}

func convertErrorObject(errobj *commonapi.Error) error {
	if errobj == nil {
		return nil
	}

	switch errobj.Code {
	case commonapi.ErrChunkMismatch:
		return fmt.Errorf("%w: %v", ErrChunkMismatch, errobj.Message)
	case commonapi.ErrSessionExists:
		return fmt.Errorf("%w: %v", ErrSessionExists, errobj.Message)
	case commonapi.ErrSessionNotFound:
		return fmt.Errorf("%w: %v", ErrSessionNotFound, errobj.Message)
	case commonapi.ErrConversationNotFound:
		return fmt.Errorf("%w: %v", ErrConversationNotFound, errobj.Message)
	case commonapi.ErrStreamNotFound:
		return fmt.Errorf("%w: %v", ErrStreamNotFound, errobj.Message)
	case commonapi.ErrSessionNotDone:
		return fmt.Errorf("%w: %v", ErrReplayNotDone, errobj.Message)
	case commonapi.ErrSessionDone:
		return fmt.Errorf("%w: %v", ErrReplayDone, errobj.Message)
	case commonapi.ErrStall:
		return fmt.Errorf("%w: %v", ErrReplayStalled, errobj.Message)
	case commonapi.ErrCanceled:
		return fmt.Errorf("%w: %v", ErrReplayCanceled, errobj.Message)
	case commonapi.ErrFailed:
		return fmt.Errorf("%w: %v", ErrReplayFailed, errobj.Message)
	case commonapi.ErrInvalidPlaybookFilename:
		return fmt.Errorf("%w: %v", ErrInvalidPlaybookFilename, errobj.Message)
	case commonapi.ErrCannotOpenPlaybook:
		return fmt.Errorf("%w: %v", ErrCannotOpenPlaybook, errobj.Message)
	default:
		return fmt.Errorf("%w: %v", ErrUnknown, errobj.Message)
	}
}
