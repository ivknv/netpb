package http

import (
	"fmt"

	commonapi "github.com/ivknv/netpb/pkg/api/openapi/common"
	"github.com/ivknv/netpb/pkg/client/replay"
	"github.com/ivknv/netpb/pkg/types"
)

func convertErrorObject(errobj *commonapi.Error) error {
	if errobj == nil {
		return nil
	}

	switch errobj.Code {
	case commonapi.ErrChunkMismatch:
		err := &replay.ChunkMismatchError{}
		if errobj.ReplayId != nil {
			err.ReplayID = types.ConversationReplayID(*errobj.ReplayId)
		}

		if errobj.Slot != nil {
			err.Slot = types.Slot(*errobj.Slot)
		}

		if errobj.Sender != nil {
			err.Sender = types.Sender(*errobj.Sender)
		}

		if errobj.Receiver != nil {
			err.Receiver = types.Receiver(*errobj.Receiver)
		}

		if errobj.PreviousHash != nil {
			err.PreviousHash = *errobj.PreviousHash
		}

		if errobj.MinSequenceNumber != nil {
			err.MinSequenceNumber = types.SequenceNumber(*errobj.MinSequenceNumber)
		}

		if errobj.Data != nil {
			err.DataInfo = &replay.MismatchedDataInfo{}
			err.DataInfo.Data = string(*errobj.Data)

			if errobj.Hash != nil {
				err.DataInfo.Hash = *errobj.Hash
			}

			if errobj.EndOfMessage != nil {
				err.DataInfo.EndOfMessage = *errobj.EndOfMessage
			}

			if errobj.EndOfStream != nil {
				err.DataInfo.EndOfStream = *errobj.EndOfStream
			}

			if errobj.EndOfConversation != nil {
				err.DataInfo.EndOfConversation = *errobj.EndOfConversation
			}
		}

		return fmt.Errorf("%w: %v", err, errobj.Message)
	case commonapi.ErrSessionExists:
		return fmt.Errorf("%w: %v", replay.ErrSessionExists, errobj.Message)
	case commonapi.ErrSessionNotFound:
		return fmt.Errorf("%w: %v", replay.ErrSessionNotFound, errobj.Message)
	case commonapi.ErrConversationNotFound:
		return fmt.Errorf("%w: %v", replay.ErrConversationNotFound, errobj.Message)
	case commonapi.ErrStreamNotFound:
		return fmt.Errorf("%w: %v", replay.ErrStreamNotFound, errobj.Message)
	case commonapi.ErrSessionNotDone:
		return fmt.Errorf("%w: %v", replay.ErrReplayNotDone, errobj.Message)
	case commonapi.ErrSessionDone:
		return fmt.Errorf("%w: %v", replay.ErrReplayDone, errobj.Message)
	case commonapi.ErrStall:
		return fmt.Errorf("%w: %v", replay.ErrReplayStalled, errobj.Message)
	case commonapi.ErrCanceled:
		return fmt.Errorf("%w: %v", replay.ErrReplayCanceled, errobj.Message)
	case commonapi.ErrFailed:
		return fmt.Errorf("%w: %v", replay.ErrReplayFailed, errobj.Message)
	case commonapi.ErrInvalidPlaybookFilename:
		return fmt.Errorf("%w: %v", replay.ErrInvalidPlaybookFilename, errobj.Message)
	case commonapi.ErrCannotOpenPlaybook:
		return fmt.Errorf("%w: %v", replay.ErrCannotOpenPlaybook, errobj.Message)
	default:
		return fmt.Errorf("%w: %v", replay.ErrUnknown, errobj.Message)
	}
}
