package base

import (
	"errors"
	"fmt"

	commonapi "github.com/ivknv/netpb/pkg/api/openapi/common"
)

var (
	ErrMismatch        error = errors.New("Mismatch during replay")
	ErrSessionNotFound error = errors.New("Session not found")
	ErrSessionNotDone  error = errors.New("Session is not done")
	ErrSessionStalled  error = errors.New("Replay session has stalled")
	ErrSession         error = errors.New("Session error")
)

func convertErrorObject(errobj *commonapi.Error) error {
	if errobj == nil {
		return nil
	}

	switch errobj.Code {
	case commonapi.SessionNotFound:
		return fmt.Errorf("%w: %v", ErrSessionNotFound, errobj.Message)
	case commonapi.FlowMismatch:
		return fmt.Errorf("%w: %v", ErrMismatch, errobj.Message)
	case commonapi.NoMatchingFlow:
		return fmt.Errorf("%w: %v", ErrMismatch, errobj.Message)
	case commonapi.ReplaySessionStalled:
		return fmt.Errorf("%w: %v", ErrSessionStalled, errobj.Message)
	default:
		return fmt.Errorf("%w: %v", ErrSession, errobj.Message)
	}
}
