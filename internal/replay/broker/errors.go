package broker

import "errors"

// ErrUndeliverable indicates that it is not possible to send/receive the chunk.
var ErrUndeliverable = errors.New("chunk cannot be delivered")

var errHedgeCanceled error = errors.New("Subscriber's hedge has been cancelled")
var errHedgeFailed error = errors.New("Subscriber's hedge has failed")
