package loopback

import "errors"

var (
	ErrAmbiguousDirection error = errors.New("cannot determine message direction because of misconfigured loopback agent roles")
	ErrNoAgentRoleMatched error = errors.New("chunk's sender/receiver values don't match any of the configured loopback agent roles")
	ErrChunkInconsistency error = errors.New("chunk's fields are inconsistent")
)
