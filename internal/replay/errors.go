package replay

import (
	"errors"

	"github.com/ivknv/netpb/pkg/types"
)

var (
	ErrSessionDone = errors.New("replay session is already done")
	ErrStall       = errors.New("replay session has stalled")
	ErrCanceled    = errors.New("replay session has been cancelled")

	// ErrCannotOpenPlaybook is returned when a playbook ([ReplayInput]) cannot
	// be opened.
	ErrCannotOpenPlaybook = errors.New("cannot open playbook")
)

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

// IsReplayError returns true if the err is a replay error, false otherwise.
func IsReplayError(err error) bool {
	if _, ok := errors.AsType[*ChunkMismatchError](err); ok {
		return true
	}

	return errors.Is(err, ErrSessionDone) ||
		errors.Is(err, ErrStall) ||
		errors.Is(err, ErrCanceled)
}
