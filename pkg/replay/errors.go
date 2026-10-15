package replay

import (
	"errors"

	"github.com/ivknv/netpb/pkg/types"
)

var (
	// ErrReplayConversationNotFound means requested conversation replay does not exist.
	ErrReplayConversationNotFound = errors.New("conversation replay not found")

	// ErrReplayStreamNotFound means requested stream replay does not exist.
	ErrReplayStreamNotFound = errors.New("stream replay not found")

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

	// ErrReplaySessionExists means the requested replay session could not be
	// started because it's already active.
	ErrReplaySessionExists = errors.New("replay session already exists")

	// ErrReplaySessionNotFound means requested replay session does not exist.
	ErrReplaySessionNotFound = errors.New("replay session not found")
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
