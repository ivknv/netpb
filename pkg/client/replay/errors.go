package replay

import (
	"errors"
	"fmt"

	commonapi "github.com/ivknv/netpb/pkg/api/openapi/common"
	"github.com/ivknv/netpb/pkg/types"
)

var (
	// ErrChunkMismatch means a mismatch has been encountered during replay.
	ErrChunkMismatch = errors.New("chunk mismatch during replay")

	// ErrConversationNotFound means requested conversation replay does not exist.
	ErrConversationNotFound = errors.New("conversation not found")

	// ErrStreamNotFound means requested stream replay does not exist.
	ErrStreamNotFound = errors.New("stream not found")

	// ErrSessionNotFound means requested replay session does not exist.
	ErrSessionNotFound = errors.New("replay session not found")

	// ErrSessionExists means the requested replay session could not be started
	// because it's already active.
	ErrSessionExists = errors.New("replay session already exists")

	// ErrReplayNotDone means the requested operation cannot be performed
	// because the replay session is not done yet.
	ErrReplayNotDone = errors.New("replay session is not done")

	// ErrReplayDone means the requested operation cannot be performed because
	// the replay session is already done.
	ErrReplayDone = errors.New("replay session is already done")

	// ErrReplayStalled means the replay session has stalled due to lack of
	// progress.
	ErrReplayStalled = errors.New("replay session has stalled")

	// ErrReplayFailed means the replay session has failed.
	ErrReplayFailed = errors.New("replay session failed")

	// ErrReplayCanceled means the replay session has been canceled.
	ErrReplayCanceled = errors.New("replay session was canceled")

	// ErrInvalidPlaybookFilename means the provided playbook filename was invalid.
	ErrInvalidPlaybookFilename = errors.New("invalid playbook filename")

	// ErrCannotOpenPlaybook means the requested playbook cannot be opened for
	// the replay session.
	ErrCannotOpenPlaybook = errors.New("cannot open the playbook")

	// ErrUnknown means the server returned an unknown error code.
	ErrUnknown = errors.New("unknown replay session error")
)

// UnexpectedStatusError is an error that is returned when the server returns
// an unexpected status code.
type UnexpectedStatusError struct {
	StatusCode int // Returned HTTP status code
}

func (e *UnexpectedStatusError) Error() string {
	return fmt.Sprintf("unexpected status code %v", e.StatusCode)
}

// MismatchedDataInfo groups information about the mismatch chunk data.
type MismatchedDataInfo struct {
	// Data is the offending chunk's data.
	Data string

	// Hash is the offending chunk's hash. May be empty if not applicable (e.g.
	// incomplete chunk).
	Hash string

	// EndOfMessage is the offending chunk's end of message flag.
	EndOfMessage bool

	// EndOfMessage is the offending chunk's end of stream flag.
	EndOfStream bool

	// EndOfMessage is the offending chunk's end of conversation flag.
	EndOfConversation bool
}

// ChunkMismatchError is returned when there's a mismatch during replay.
type ChunkMismatchError struct {
	// ReplayID is the ID of the affected conversation replay ID.
	ReplayID types.ConversationReplayID

	// Slot is the affected stream's slot number.
	Slot types.Slot

	// Sender is the affected message's sender peer name.
	Sender types.Sender

	// Receiver is the affected message's receiver peer name.
	Receiver types.Receiver

	// PreviousHash is the hash held by the slot that preceded the error.
	PreviousHash string

	// Information about the offending chunk's data that was sent and didn't
	// match (available only on write mismatches).
	DataInfo *MismatchedDataInfo

	// Minimum sequence number that was required for the chunk.
	MinSequenceNumber types.SequenceNumber
}

func (e *ChunkMismatchError) Error() string {
	return "chunk mismatch during replay"
}

// IsReplayError returns true if the provided error is a replay session error
// and false otherwise.
func IsReplayError(err error) bool {
	if _, ok := errors.AsType[*UnexpectedStatusError](err); ok {
		return true
	}

	if _, ok := errors.AsType[*ChunkMismatchError](err); ok {
		return true
	}

	return errors.Is(err, ErrChunkMismatch) ||
		errors.Is(err, ErrConversationNotFound) ||
		errors.Is(err, ErrStreamNotFound) ||
		errors.Is(err, ErrSessionNotFound) ||
		errors.Is(err, ErrSessionExists) ||
		errors.Is(err, ErrReplayNotDone) ||
		errors.Is(err, ErrReplayDone) ||
		errors.Is(err, ErrReplayStalled) ||
		errors.Is(err, ErrReplayFailed) ||
		errors.Is(err, ErrReplayCanceled) ||
		errors.Is(err, ErrUnknown) ||
		errors.Is(err, ErrInvalidPlaybookFilename) ||
		errors.Is(err, ErrCannotOpenPlaybook)
}

func convertErrorObject(errobj *commonapi.Error) error {
	if errobj == nil {
		return nil
	}

	switch errobj.Code {
	case commonapi.ErrChunkMismatch:
		err := &ChunkMismatchError{}
		if errobj.ReplayID != nil {
			err.ReplayID = types.ConversationReplayID(*errobj.ReplayID)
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
			err.DataInfo = &MismatchedDataInfo{}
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
		return fmt.Errorf("%w: %v", ErrSessionExists, errobj.Message)
	case commonapi.ErrSessionNotFound:
		return fmt.Errorf("%w: %v", ErrSessionNotFound, errobj.Message)
	case commonapi.ErrConversationNotFound:
		return fmt.Errorf("%w: %v", ErrConversationNotFound, errobj.Message)
	case commonapi.ErrStreamNotFound:
		return fmt.Errorf("%w: %v", ErrStreamNotFound, errobj.Message)
	case commonapi.ErrSessionNotDone:
		return fmt.Errorf("%w: %v", ErrReplayNotDone, errobj.Message)
	case commonapi.ErrSessionDone:
		return fmt.Errorf("%w: %v", ErrReplayDone, errobj.Message)
	case commonapi.ErrStall:
		return fmt.Errorf("%w: %v", ErrReplayStalled, errobj.Message)
	case commonapi.ErrCanceled:
		return fmt.Errorf("%w: %v", ErrReplayCanceled, errobj.Message)
	case commonapi.ErrFailed:
		return fmt.Errorf("%w: %v", ErrReplayFailed, errobj.Message)
	case commonapi.ErrInvalidPlaybookFilename:
		return fmt.Errorf("%w: %v", ErrInvalidPlaybookFilename, errobj.Message)
	case commonapi.ErrCannotOpenPlaybook:
		return fmt.Errorf("%w: %v", ErrCannotOpenPlaybook, errobj.Message)
	default:
		return fmt.Errorf("%w: %v", ErrUnknown, errobj.Message)
	}
}
