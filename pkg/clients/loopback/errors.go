package loopback

import "errors"

var (
	ErrAmbiguousDirection  error = errors.New("Cannot determine flow direction because of misconfigured loopback client roles")
	ErrNoClientRoleMatched error = errors.New("Chunk's sender/receiver values don't match any of the configured loopback client roles")
	ErrChunkInconsistency  error = errors.New("Chunk's fields are inconsistent")
)
