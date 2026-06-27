package loopback

import "errors"

var (
	ErrAmbiguousDirection  error = errors.New("cannot determine flow direction because of misconfigured loopback client roles")
	ErrNoClientRoleMatched error = errors.New("chunk's sender/receiver values don't match any of the configured loopback client roles")
	ErrChunkInconsistency  error = errors.New("chunk's fields are inconsistent")
)
