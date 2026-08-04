package replay

import "errors"

var (
	ErrStreamMismatch    = errors.New("stream mismatch, got an unexpected chunk of data")
	ErrNoMatchingStream  = errors.New("no matching stream found")
	ErrStreamIsAmbiguous = errors.New("multiple possible matching streams, choice is ambiguous")
	ErrStall             = errors.New("replay session has stalled")
	ErrCanceled         = errors.New("replay session has been cancelled")

	// Errors that are specific to [streamRouter.ClaimStream]
	errClaimStaleSequenceNumber error = errors.New("stale MinSequenceNumber")
	errClaimConflict error = errors.New("stream already claimed")

	// Errors that are specific to [streamRouter.RerouteStream]
	errStaleReroute error = errors.New("rerouting failed due to stale data")
	errRerouteConflict error = errors.New("cannot reroute the stream due to conflict, try another signature")
	errRerouteStaleSequenceNumber error = errors.New("reroute failed due to stale chunk's SequenceNumber, try another signature")
)

func IsReplayError(err error) bool {
	return errors.Is(err, ErrStreamMismatch) ||
		errors.Is(err, ErrNoMatchingStream) ||
		errors.Is(err, ErrStreamIsAmbiguous) ||
		errors.Is(err, ErrStall) ||
		errors.Is(err, ErrCanceled)
}
