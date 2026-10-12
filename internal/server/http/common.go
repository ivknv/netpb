package http

import (
	"strings"

	commonapi "github.com/ivknv/netpb/pkg/api/openapi/common"
)

func validateSessionKey(key commonapi.SessionKey) *commonapi.Error {
	minLength := 1
	maxLength := 64

	if len(key) < minLength || len(key) > maxLength {
		return &commonapi.Error{
			Code:    commonapi.ErrBadRequest,
			Message: "Session keys must be between 1 and 64 characters (inclusive)",
		}
	}

	return nil
}

func validatePeerName(peerName commonapi.PeerName) *commonapi.Error {
	minPeerNameLength := 1
	maxPeerNameLength := 1024

	if len(peerName) < minPeerNameLength || len(peerName) > maxPeerNameLength {
		return &commonapi.Error{
			Code:    commonapi.ErrBadRequest,
			Message: "Peer names must be between 1 and 1024 characters (inclusive)",
		}
	}

	return nil
}

func validatePlaybookName(playbookName string) *commonapi.Error {
	if len(playbookName) == 0 ||
		strings.Contains(playbookName, "/") ||
		strings.Contains(playbookName, "\\") ||
		playbookName == ".." ||
		playbookName == "." {
		return &commonapi.Error{
			Code:    commonapi.ErrInvalidPlaybookFilename,
			Message: "Invalid playbook filename",
		}
	}

	return nil
}
