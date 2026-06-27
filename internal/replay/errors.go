package replay

import "errors"

var (
	ErrFlowMismatch   = errors.New("flow mismatch, got an unexpected chunk of data")
	ErrNoMatchingFlow = errors.New("no matching flow found")
	ErrAmbiguousFlow  = errors.New("multiple possible matching flows, choice is ambiguous")
	ErrStall          = errors.New("replay session has stalled")
)

func IsReplayError(err error) bool {
	return errors.Is(err, ErrFlowMismatch) ||
		errors.Is(err, ErrNoMatchingFlow) ||
		errors.Is(err, ErrAmbiguousFlow) ||
		errors.Is(err, ErrStall)
}
