package record

import "errors"

var (
	ErrConflict                = errors.New("resource already in use")
	ErrUnfinishedMessage       = errors.New("previous message was left unfinished")
	ErrUnfinishedStreams = errors.New("there are unfinished streams")
	ErrMessageIsFinalized      = errors.New("message is already finalized")
	ErrStreamIsFinalized = errors.New("stream is already finalized")
)

// Returns true if err is associated with [RecordSession].
func IsRecordError(err error) bool {
	return errors.Is(err, ErrConflict) ||
		errors.Is(err, ErrUnfinishedMessage) ||
		errors.Is(err, ErrUnfinishedStreams) ||
		errors.Is(err, ErrMessageIsFinalized) ||
		errors.Is(err, ErrStreamIsFinalized)
}
