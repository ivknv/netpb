package replay

import "errors"

var (
	ErrStreamMismatch    = errors.New("stream mismatch, got an unexpected chunk of data")
	ErrNoMatchingStream  = errors.New("no matching stream found")
	ErrStreamIsAmbiguous = errors.New("multiple possible matching streams, choice is ambiguous")
	ErrStall             = errors.New("replay session has stalled")
)

func IsReplayError(err error) bool {
	return errors.Is(err, ErrStreamMismatch) ||
		errors.Is(err, ErrNoMatchingStream) ||
		errors.Is(err, ErrStreamIsAmbiguous) ||
		errors.Is(err, ErrStall)
}
