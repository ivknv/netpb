package replay

import (
	"fmt"

	"github.com/ivknv/netpb/pkg/database"
)

// Simple cache that stores a mapping of last claimed conversation IDs for each
// signature. This is used to accelerate conversation claim loops in
// [ConversationReplay]. This allows to cut down the number of database queries
// on loop retries to a minimum.
type conversationClaimCache struct {
	entries map[signatureKey]int64
}

// Make new [conversationClaimCache] instance.
func newConversationClaimCache() conversationClaimCache {
	return conversationClaimCache{entries: make(map[signatureKey]int64)}
}

// Get the last claimed conversation ID for the provided signature. The
// signature must be one of [database.OutgoingMessageSignature],
// [database.IncomingMessageSignature], or [database.AnyMessageSignature].
//
// If found in the cache, returns the last claimed conversation ID.
// If not found, returns 0.
func (c *conversationClaimCache) GetLastClaimedID(signature any) int64 {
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

// Set the last claimed conversation ID for the provided signature.  The
// signature must be one of [database.OutgoingMessageSignature],
// [database.IncomingMessageSignature], or [database.AnyMessageSignature].
func (c *conversationClaimCache) SetLastClaimedID(signature any, conversationID int64) {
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

	c.entries[key] = conversationID
}

type signatureType int

const (
	signatureTypeSend signatureType = 1
	signatureTypeRecv signatureType = 2
	signatureTypeAny  signatureType = 3
)

type signatureKey struct {
	Type signatureType

	ChunkNumber int64
	Peer1       string
	Peer2       string
	HashSoFar   string
	Final       bool
	Label       string
}

func convertOutgoingMsgSigToKey(sendSig database.OutgoingMessageSignature) signatureKey {
	return signatureKey{
		Type:        signatureTypeSend,
		ChunkNumber: sendSig.ChunkNumber,
		Peer1:       sendSig.Sender,
		Peer2:       sendSig.Receiver,
		HashSoFar:   sendSig.HashSoFar,
		Final:       sendSig.Final,
		Label:       sendSig.Label,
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
