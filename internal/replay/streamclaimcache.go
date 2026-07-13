package replay

import (
	"fmt"

	"github.com/ivknv/netpb/pkg/database"
)

// Simple cache that stores a mapping of last claimed stream IDs for each
// signature. This is used to accelerate stream claim loops in
// [StreamReplay]. This allows to cut down the number of database queries
// on loop retries to a minimum.
type streamReplayCache struct {
	entries map[signatureKey]int64
}

// Make new [streamReplayCache] instance.
func newStreamClaimCache() streamReplayCache {
	return streamReplayCache{entries: make(map[signatureKey]int64)}
}

// Get the last claimed stream ID for the provided signature. The
// signature must be one of [database.ContentSignature],
// [database.DirectionSignature], or [database.PeerSignature].
//
// If found in the cache, returns the last claimed stream ID.
// If not found, returns 0.
func (c *streamReplayCache) GetLastClaimedID(signature any) int64 {
	var key signatureKey

	switch sig := signature.(type) {
	case database.ContentSignature:
		key = convertContentSigToKey(sig)
	case database.DirectionSignature:
		key = convertDirectionSigToKey(sig)
	case database.PeerSignature:
		key = convertPeerSigToKey(sig)
	default:
		panic(fmt.Errorf("invalid signature type: %T", signature))
	}

	return c.entries[key]
}

// Set the last claimed stream ID for the provided signature.  The
// signature must be one of [database.ContentSignature],
// [database.DirectionSignature], or [database.PeerSignature].
func (c *streamReplayCache) SetLastClaimedID(signature any, streamID int64) {
	var key signatureKey

	switch sig := signature.(type) {
	case database.ContentSignature:
		key = convertContentSigToKey(sig)
	case database.DirectionSignature:
		key = convertDirectionSigToKey(sig)
	case database.PeerSignature:
		key = convertPeerSigToKey(sig)
	default:
		panic(fmt.Errorf("invalid signature type: %T", signature))
	}

	c.entries[key] = streamID
}

type signatureType int

const (
	signatureTypeSend signatureType = 1
	signatureTypeRecv signatureType = 2
	signatureTypeAny  signatureType = 3
)

type signatureKey struct {
	Type signatureType

	Peer1     string
	Peer2     string
	HashSoFar string
}

func convertContentSigToKey(sendSig database.ContentSignature) signatureKey {
	return signatureKey{
		Type:      signatureTypeSend,
		HashSoFar: sendSig.HashSoFar,
	}
}

func convertDirectionSigToKey(recvSig database.DirectionSignature) signatureKey {
	return signatureKey{
		Type:  signatureTypeRecv,
		Peer1: recvSig.Sender,
		Peer2: recvSig.Receiver,
	}
}

func convertPeerSigToKey(anySig database.PeerSignature) signatureKey {
	return signatureKey{
		Type:  signatureTypeAny,
		Peer1: anySig.Peer1,
		Peer2: anySig.Peer2,
	}
}
