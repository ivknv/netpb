package client

import (
	"errors"
	"fmt"

	commonapi "github.com/ivknv/netpb/pkg/api/openapi/common"
)

var (
	ErrMismatch        error = errors.New("mismatch during replay")
	ErrSessionNotFound error = errors.New("session not found")
	ErrSessionNotDone  error = errors.New("session is not done")
	ErrSessionStalled  error = errors.New("replay session has stalled")
	ErrSession         error = errors.New("session error")
)

func convertErrorObject(errobj *commonapi.Error) error {
	if errobj == nil {
		return nil
	}

	switch errobj.Code {
	case commonapi.SessionNotFound:
		return fmt.Errorf("%w: %v", ErrSessionNotFound, errobj.Message)
	case commonapi.SessionNotDone:
		return fmt.Errorf("%w: %v", ErrSessionNotDone, errobj.Message)
	case commonapi.MessageMismatch:
		return fmt.Errorf("%w: %v", ErrMismatch, errobj.Message)
	case commonapi.NoMatchingMessage:
		return fmt.Errorf("%w: %v", ErrMismatch, errobj.Message)
	case commonapi.ReplaySessionStalled:
		return fmt.Errorf("%w: %v", ErrSessionStalled, errobj.Message)
	default:
		return fmt.Errorf("%w: %v", ErrSession, errobj.Message)
	}
}
