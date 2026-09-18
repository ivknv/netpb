package broker

import "errors"

// ErrUndeliverable indicates that it is not possible to send/receive the chunk.
var ErrUndeliverable = errors.New("chunk cannot be delivered")

// ErrInvalidState indicates that the broker is in an invalid state, possibly
// due to invalid or inconsistent chunks
var ErrInvalidState = errors.New("invalid broker state")

var errHedgeCanceled error = errors.New("subscriber's hedge has been cancelled")
var errHedgeFailed error = errors.New("subscriber's hedge has failed")
