package http

import (
	"fmt"

	commonapi "github.com/ivknv/netpb/pkg/api/openapi/common"
	"github.com/ivknv/netpb/pkg/client"
	"github.com/ivknv/netpb/pkg/playbookstore"
	"github.com/ivknv/netpb/pkg/record"
)

func convertErrorObject(errobj *commonapi.Error) error {
	if errobj == nil {
		return nil
	}

	switch errobj.Code {
	case commonapi.ErrRecordSessionNotFound:
		return fmt.Errorf("%w: %v", record.ErrRecordSessionNotFound, errobj.Message)
	case commonapi.ErrRecordSessionExists:
		return fmt.Errorf("%w: %v", record.ErrRecordSessionExists, errobj.Message)
	case commonapi.ErrRecordConversationNotFound:
		return fmt.Errorf("%w: %v", record.ErrRecordConversationNotFound, errobj.Message)
	case commonapi.ErrRecordStreamExists:
		return fmt.Errorf("%w: %v", record.ErrRecordStreamExists, errobj.Message)
	case commonapi.ErrRecordUnfinishedMessage:
		return fmt.Errorf("%w: %v", record.ErrRecordUnfinishedMessage, errobj.Message)
	case commonapi.ErrRecordUnfinishedConversations:
		return fmt.Errorf("%w: %v", record.ErrRecordUnfinishedConversations, errobj.Message)
	case commonapi.ErrRecordUnfinishedStreams:
		return fmt.Errorf("%w: %v", record.ErrRecordUnfinishedStreams, errobj.Message)
	case commonapi.ErrRecordStreamFinalized:
		return fmt.Errorf("%w: %v", record.ErrRecordStreamFinalized, errobj.Message)
	case commonapi.ErrRecordConversationFinalized:
		return fmt.Errorf("%w: %v", record.ErrRecordConversationFinalized, errobj.Message)
	case commonapi.ErrRecordConversationNotEmpty:
		return fmt.Errorf("%w: %v", record.ErrRecordConversationNotEmpty, errobj.Message)
	case commonapi.ErrInvalidPlaybookName:
		return fmt.Errorf("%w: %v", playbookstore.ErrInvalidPlaybookName, errobj.Message)
	case commonapi.ErrCannotCreatePlaybook:
		return fmt.Errorf("%w: %v", playbookstore.ErrCannotCreatePlaybook, errobj.Message)
	default:
		return fmt.Errorf("%w: %v", client.ErrUnknown, errobj.Message)
	}
}
