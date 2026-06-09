package replay

import "errors"

var (
	ErrFlowMismatch   = errors.New("Flow mismatch, got an unexpected chunk of data")
	ErrNoMatchingFlow = errors.New("No matching flow found")
	ErrStall          = errors.New("Replay session has stalled")
)

func IsReplayError(err error) bool {
	return errors.Is(err, ErrFlowMismatch) ||
		errors.Is(err, ErrNoMatchingFlow) ||
		errors.Is(err, ErrStall)
}
