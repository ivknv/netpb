package replay

import "errors"

var (
	ErrMessageMismatch    = errors.New("message mismatch, got an unexpected chunk of data")
	ErrNoMatchingMessage  = errors.New("no matching message found")
	ErrMessageIsAmbiguous = errors.New("multiple possible matching messages, choice is ambiguous")
	ErrStall              = errors.New("replay session has stalled")
)

func IsReplayError(err error) bool {
	return errors.Is(err, ErrMessageMismatch) ||
		errors.Is(err, ErrNoMatchingMessage) ||
		errors.Is(err, ErrMessageIsAmbiguous) ||
		errors.Is(err, ErrStall)
}
