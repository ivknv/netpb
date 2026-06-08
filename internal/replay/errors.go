package replay

import "errors"

var (
	ErrFlowMismatch = errors.New("Flow mismatch, got an unexpected chunk of data")
	ErrNoMatchingFlow = errors.New("No matching flow found")
)
