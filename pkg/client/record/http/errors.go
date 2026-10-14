package http

import (
	"fmt"

	commonapi "github.com/ivknv/netpb/pkg/api/openapi/common"
	"github.com/ivknv/netpb/pkg/client/record"
)

func convertErrorObject(errobj *commonapi.Error) error {
	if errobj == nil {
		return nil
	}

	switch errobj.Code {
	case commonapi.ErrSessionNotFound:
		return fmt.Errorf("%w: %v", record.ErrSessionNotFound, errobj.Message)
	case commonapi.ErrSessionExists:
		return fmt.Errorf("%w: %v", record.ErrSessionExists, errobj.Message)
	case commonapi.ErrConversationNotFound:
		return fmt.Errorf("%w: %v", record.ErrConversationNotFound, errobj.Message)
	case commonapi.ErrFailed:
		return fmt.Errorf("%w: %v", record.ErrRecordingFailed, errobj.Message)
	case commonapi.ErrConflict:
		return fmt.Errorf("%w: %v", record.ErrConflict, errobj.Message)
	case commonapi.ErrUnfinishedMessage:
		return fmt.Errorf("%w: %v", record.ErrUnfinishedMessage, errobj.Message)
	case commonapi.ErrUnfinishedConversations:
		return fmt.Errorf("%w: %v", record.ErrUnfinishedConversations, errobj.Message)
	case commonapi.ErrUnfinishedStreams:
		return fmt.Errorf("%w: %v", record.ErrUnfinishedStreams, errobj.Message)
	case commonapi.ErrStreamFinalized:
		return fmt.Errorf("%w: %v", record.ErrStreamFinalized, errobj.Message)
	case commonapi.ErrConversationFinalized:
		return fmt.Errorf("%w: %v", record.ErrConversationFinalized, errobj.Message)
	case commonapi.ErrInvalidPlaybookFilename:
		return fmt.Errorf("%w: %v", record.ErrInvalidPlaybookFilename, errobj.Message)
	case commonapi.ErrConversationNotEmpty:
		return fmt.Errorf("%w: %v", record.ErrConversationNotEmpty, errobj.Message)
	case commonapi.ErrCannotCreatePlaybook:
		return fmt.Errorf("%w: %v", record.ErrCannotCreatePlaybook, errobj.Message)
	default:
		return fmt.Errorf("%w: %v", record.ErrUnknown, errobj.Message)
	}
}
