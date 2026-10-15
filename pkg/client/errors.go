package client

import (
	"errors"
	"fmt"
)

// ErrUnknown means the server returned an unknown error code.
var ErrUnknown = errors.New("unknown session error")

// UnexpectedStatusError is an error that is returned when the server returns
// an unexpected status code.
type UnexpectedStatusError struct {
	StatusCode int // Returned HTTP status code
}

func (e UnexpectedStatusError) Error() string {
	return fmt.Sprintf("unexpected status code %v", e.StatusCode)
}
