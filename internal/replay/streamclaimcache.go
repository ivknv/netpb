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
// signature must be one of [database.OutgoingMessageSignature],
// [database.IncomingMessageSignature], or [database.AnyMessageSignature].
//
// If found in the cache, returns the last claimed stream ID.
// If not found, returns 0.
func (c *streamReplayCache) GetLastClaimedID(signature any) int64 {
	var key signatureKey

	switch sig := signature.(type) {
	case database.OutgoingMessageSignature:
		key = convertOutgoingMsgSigToKey(sig)
	case database.IncomingMessageSignature:
		key = convertIncomingMsgSigToKey(sig)
	case database.AnyMessageSignature:
		key = convertAnyMsgSigToKey(sig)
	default:
		panic(fmt.Errorf("invalid signature type: %T", signature))
	}

	return c.entries[key]
}

// Set the last claimed stream ID for the provided signature.  The
// signature must be one of [database.OutgoingMessageSignature],
// [database.IncomingMessageSignature], or [database.AnyMessageSignature].
func (c *streamReplayCache) SetLastClaimedID(signature any, streamID int64) {
	var key signatureKey

	switch sig := signature.(type) {
	case database.OutgoingMessageSignature:
		key = convertOutgoingMsgSigToKey(sig)
	case database.IncomingMessageSignature:
		key = convertIncomingMsgSigToKey(sig)
	case database.AnyMessageSignature:
		key = convertAnyMsgSigToKey(sig)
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

	ChunkNumber  int64
	Peer1        string
	Peer2        string
	HashSoFar    string
	EndOfMessage bool
	Label        string
}

func convertOutgoingMsgSigToKey(sendSig database.OutgoingMessageSignature) signatureKey {
	return signatureKey{
		Type:         signatureTypeSend,
		ChunkNumber:  sendSig.ChunkNumber,
		Peer1:        sendSig.Sender,
		Peer2:        sendSig.Receiver,
		HashSoFar:    sendSig.HashSoFar,
		EndOfMessage: sendSig.EndOfMessage,
		Label:        sendSig.Label,
	}
}

func convertIncomingMsgSigToKey(recvSig database.IncomingMessageSignature) signatureKey {
	return signatureKey{
		Type:  signatureTypeRecv,
		Peer1: recvSig.Sender,
		Peer2: recvSig.Receiver,
		Label: recvSig.Label,
	}
}

func convertAnyMsgSigToKey(anySig database.AnyMessageSignature) signatureKey {
	return signatureKey{
		Type:  signatureTypeAny,
		Peer1: anySig.AgentRole,
		Peer2: anySig.ServerRole,
		Label: anySig.Label,
	}
}
