package http

import (
	"fmt"

	commonapi "github.com/ivknv/netpb/pkg/api/openapi/common"
	"github.com/ivknv/netpb/pkg/client"
	"github.com/ivknv/netpb/pkg/playbookstore"
	"github.com/ivknv/netpb/pkg/replay"
	"github.com/ivknv/netpb/pkg/types"
)

func convertErrorObject(errobj *commonapi.Error) error {
	if errobj == nil {
		return nil
	}

	switch errobj.Code {
	case commonapi.ErrReplayChunkMismatch:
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
	case commonapi.ErrReplaySessionExists:
		return fmt.Errorf("%w: %v", replay.ErrReplaySessionExists, errobj.Message)
	case commonapi.ErrReplaySessionNotFound:
		return fmt.Errorf("%w: %v", replay.ErrReplaySessionNotFound, errobj.Message)
	case commonapi.ErrReplayConversationNotFound:
		return fmt.Errorf("%w: %v", replay.ErrReplayConversationNotFound, errobj.Message)
	case commonapi.ErrReplayStreamNotFound:
		return fmt.Errorf("%w: %v", replay.ErrReplayStreamNotFound, errobj.Message)
	case commonapi.ErrReplayNotDone:
		return fmt.Errorf("%w: %v", replay.ErrReplayNotDone, errobj.Message)
	case commonapi.ErrReplayDone:
		return fmt.Errorf("%w: %v", replay.ErrReplayDone, errobj.Message)
	case commonapi.ErrReplayStalled:
		return fmt.Errorf("%w: %v", replay.ErrReplayStalled, errobj.Message)
	case commonapi.ErrReplayCanceled:
		return fmt.Errorf("%w: %v", replay.ErrReplayCanceled, errobj.Message)
	case commonapi.ErrReplayFailed:
		return fmt.Errorf("%w: %v", replay.ErrReplayFailed, errobj.Message)
	case commonapi.ErrInvalidPlaybookName:
		return fmt.Errorf("%w: %v", playbookstore.ErrInvalidPlaybookName, errobj.Message)
	case commonapi.ErrCannotOpenPlaybook:
		return fmt.Errorf("%w: %v", playbookstore.ErrCannotOpenPlaybook, errobj.Message)
	default:
		return fmt.Errorf("%w: %v", client.ErrUnknown, errobj.Message)
	}
}
