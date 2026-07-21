package replay

import (
	"fmt"
	"sync"

	"github.com/ivknv/netpb/pkg/types"
	"github.com/ivknv/netpb/pkg/database"
)

// Simple cache that stores a mapping of last claimed stream IDs for each
// signature. This is used to accelerate stream claim loops in
// [StreamReplay]. This allows to cut down the number of database queries
// on loop retries to a minimum.
type streamClaimCache struct {
	mutex sync.Mutex
	entries map[signatureKey]types.StreamID
}

// Make new [streamReplayCache] instance.
func newStreamClaimCache() *streamClaimCache {
	return &streamClaimCache{entries: make(map[signatureKey]types.StreamID)}
}

// Get the last claimed stream ID for the provided signature. The
// signature must be one of [database.ContentSignature],
// [database.DirectionSignature], or [database.PeerSignature].
//
// If found in the cache, returns the last claimed stream ID.
// If not found, returns 0.
func (c *streamClaimCache) GetLastClaimedID(signature any) types.StreamID {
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

	c.mutex.Lock()
	defer c.mutex.Unlock()

	return c.entries[key]
}

// Set the last claimed stream ID for the provided signature.  The
// signature must be one of [database.ContentSignature],
// [database.DirectionSignature], or [database.PeerSignature].
func (c *streamClaimCache) SetLastClaimedID(signature any, streamID types.StreamID) {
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

	c.mutex.Lock()
	defer c.mutex.Unlock()

	c.entries[key] = streamID
}

// Same as [streamClaimCache.SetLastClaimedID], but will default to the
// existing value if the newStreamID is smaller.
func (c *streamClaimCache) IncreaseLastClaimedID(signature any, newStreamID types.StreamID) {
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

	c.mutex.Lock()
	defer c.mutex.Unlock()

	c.entries[key] = max(c.entries[key], newStreamID)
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
		Peer1: string(recvSig.Sender),
		Peer2: string(recvSig.Receiver),
	}
}

func convertPeerSigToKey(anySig database.PeerSignature) signatureKey {
	return signatureKey{
		Type:  signatureTypeAny,
		Peer1: string(anySig.Peer1),
		Peer2: string(anySig.Peer2),
	}
}
