package broker

import "errors"

// ErrUndeliverable indicates that it is not possible to send/receive the chunk.
var ErrUndeliverable = errors.New("chunk cannot be delivered")

// ErrInvalidState indicates that the broker is in an invalid state, possibly
// due to invalid or inconsistent chunks.
var ErrInvalidState = errors.New("invalid broker state")

// ErrHedgeFailed indicates that the hedge query has failed with an error.
var ErrHedgeFailed = errors.New("hedge query has failed")

// ErrSubscriptionCanceled indicates that the subscription got canceled while
// waiting for the broker's acknowledgement after accepting.
var ErrSubscriptionCanceled = errors.New("subscription got canceled")
