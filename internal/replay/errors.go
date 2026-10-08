package replay

import "errors"

var (
	ErrChunkMismatch = errors.New("got an unexpected chunk of data")
	ErrSessionDone   = errors.New("replay session is already done")
	ErrStall         = errors.New("replay session has stalled")
	ErrCanceled      = errors.New("replay session has been cancelled")
)

func IsReplayError(err error) bool {
	return errors.Is(err, ErrChunkMismatch) ||
		errors.Is(err, ErrSessionDone) ||
		errors.Is(err, ErrStall) ||
		errors.Is(err, ErrCanceled)
}
