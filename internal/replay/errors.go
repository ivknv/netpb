package replay

import "errors"

var (
	ErrChunkMismatch = errors.New("got an unexpected chunk of data")
	ErrSessionDone   = errors.New("replay session is already done")
	ErrStall         = errors.New("replay session has stalled")
	ErrCanceled      = errors.New("replay session has been cancelled")

	// ErrCannotOpenPlaybook is returned when a playbook ([ReplayInput]) cannot
	// be opened.
	ErrCannotOpenPlaybook = errors.New("cannot open playbook")
)

// IsReplayError returns true if the err is a replay error, false otherwise.
func IsReplayError(err error) bool {
	return errors.Is(err, ErrChunkMismatch) ||
		errors.Is(err, ErrSessionDone) ||
		errors.Is(err, ErrStall) ||
		errors.Is(err, ErrCanceled)
}
