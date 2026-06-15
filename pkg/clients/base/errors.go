package base

import "errors"

var (
	ErrUnexpectedRecv  error = errors.New("Unexpected Recv() call during a replay session")
	ErrUnexpectedSend  error = errors.New("Unexpected Send() call during a replay session")
	ErrMismatch        error = errors.New("Mismatch during replay")
	ErrSessionNotFound error = errors.New("Session not found")
	ErrSessionNotDone  error = errors.New("Session is not done")
)
