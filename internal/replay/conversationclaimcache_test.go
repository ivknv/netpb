package replay

import (
	"testing"

	"github.com/ivknv/netpb/pkg/database"
)

func TestConversationClaimCache(t *testing.T) {
	t.Run("set_and_get_send_signature", func(t *testing.T) {
		cache := newConversationClaimCache()
		sig := database.OutgoingMessageSignature{
			Sender:      "client",
			Receiver:    "server",
			ChunkNumber: 0,
			HashSoFar:   "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa0",
			Final:       false,
		}

		cache.SetLastClaimedID(sig, 42)
		if got := cache.GetLastClaimedID(sig); got != 42 {
			t.Errorf("got %d, want 42", got)
		}
	})

	t.Run("set_and_get_recv_signature", func(t *testing.T) {
		cache := newConversationClaimCache()
		sig := database.IncomingMessageSignature{
			Sender:   "server",
			Receiver: "client",
		}

		cache.SetLastClaimedID(sig, 7)
		if got := cache.GetLastClaimedID(sig); got != 7 {
			t.Errorf("got %d, want 7", got)
		}
	})

	t.Run("set_and_get_any_signature", func(t *testing.T) {
		cache := newConversationClaimCache()
		sig := database.AnyMessageSignature{
			AgentRole:  "producer",
			ServerRole: "consumer",
		}

		cache.SetLastClaimedID(sig, 99)
		if got := cache.GetLastClaimedID(sig); got != 99 {
			t.Errorf("got %d, want 99", got)
		}
	})

	t.Run("overwrite_existing_key", func(t *testing.T) {
		cache := newConversationClaimCache()
		sig := database.OutgoingMessageSignature{
			Sender:      "client",
			Receiver:    "server",
			ChunkNumber: 0,
			HashSoFar:   "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa0",
			Final:       false,
		}

		cache.SetLastClaimedID(sig, 10)
		cache.SetLastClaimedID(sig, 20)
		if got := cache.GetLastClaimedID(sig); got != 20 {
			t.Errorf("got %d, want 20", got)
		}
	})

	t.Run("get_returns_0_for_unset_key", func(t *testing.T) {
		cache := newConversationClaimCache()
		setSig := database.OutgoingMessageSignature{
			Sender:      "client",
			Receiver:    "server",
			ChunkNumber: 0,
			HashSoFar:   "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa0",
			Final:       false,
		}
		querySig := database.OutgoingMessageSignature{
			Sender:      "other",
			Receiver:    "server",
			ChunkNumber: 0,
			HashSoFar:   "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb0",
			Final:       false,
		}

		cache.SetLastClaimedID(setSig, 42)
		if got := cache.GetLastClaimedID(querySig); got != 0 {
			t.Errorf("got %d, want 0", got)
		}
	})

	t.Run("different_chunk_numbers_no_collision", func(t *testing.T) {
		cache := newConversationClaimCache()
		sig0 := database.OutgoingMessageSignature{
			Sender:      "client",
			Receiver:    "server",
			ChunkNumber: 0,
			HashSoFar:   "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa0",
			Final:       false,
		}
		sig1 := database.OutgoingMessageSignature{
			Sender:      "client",
			Receiver:    "server",
			ChunkNumber: 1,
			HashSoFar:   "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa0",
			Final:       false,
		}

		cache.SetLastClaimedID(sig0, 10)
		if got := cache.GetLastClaimedID(sig1); got != 0 {
			t.Errorf("sig1 collided with sig0: got %d, want 0", got)
		}
		cache.SetLastClaimedID(sig1, 20)
		if got := cache.GetLastClaimedID(sig0); got != 10 {
			t.Errorf("sig0 value changed after setting sig1: got %d, want 10", got)
		}
	})

	t.Run("different_hashes_no_collision", func(t *testing.T) {
		cache := newConversationClaimCache()
		sigA := database.OutgoingMessageSignature{
			Sender:      "client",
			Receiver:    "server",
			ChunkNumber: 0,
			HashSoFar:   "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa0",
			Final:       false,
		}
		sigB := database.OutgoingMessageSignature{
			Sender:      "client",
			Receiver:    "server",
			ChunkNumber: 0,
			HashSoFar:   "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb0",
			Final:       false,
		}

		cache.SetLastClaimedID(sigA, 10)
		if got := cache.GetLastClaimedID(sigB); got != 0 {
			t.Errorf("sigB collided with sigA: got %d, want 0", got)
		}
	})

	t.Run("different_final_flags_no_collision", func(t *testing.T) {
		cache := newConversationClaimCache()
		sigNonFinal := database.OutgoingMessageSignature{
			Sender:      "client",
			Receiver:    "server",
			ChunkNumber: 0,
			HashSoFar:   "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa0",
			Final:       false,
		}
		sigFinal := database.OutgoingMessageSignature{
			Sender:      "client",
			Receiver:    "server",
			ChunkNumber: 0,
			HashSoFar:   "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa0",
			Final:       true,
		}

		cache.SetLastClaimedID(sigNonFinal, 10)
		if got := cache.GetLastClaimedID(sigFinal); got != 0 {
			t.Errorf("sigFinal collided with sigNonFinal: got %d, want 0", got)
		}
		cache.SetLastClaimedID(sigFinal, 20)
		if got := cache.GetLastClaimedID(sigNonFinal); got != 10 {
			t.Errorf("sigNonFinal value changed after setting sigFinal: got %d, want 10", got)
		}
	})

	t.Run("send_vs_recv_isolation", func(t *testing.T) {
		cache := newConversationClaimCache()
		sendSig := database.OutgoingMessageSignature{
			Sender:      "client",
			Receiver:    "server",
			ChunkNumber: 0,
			HashSoFar:   "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa0",
			Final:       false,
		}
		recvSig := database.IncomingMessageSignature{
			Sender:   "client",
			Receiver: "server",
		}

		cache.SetLastClaimedID(sendSig, 10)
		if got := cache.GetLastClaimedID(recvSig); got != 0 {
			t.Errorf("recvSig collided with sendSig: got %d, want 0", got)
		}
	})

	t.Run("send_vs_any_isolation", func(t *testing.T) {
		cache := newConversationClaimCache()
		sendSig := database.OutgoingMessageSignature{
			Sender:      "client",
			Receiver:    "server",
		}
		anySig := database.AnyMessageSignature{
			AgentRole:  "client",
			ServerRole: "server",
		}

		cache.SetLastClaimedID(sendSig, 10)
		if got := cache.GetLastClaimedID(anySig); got != 0 {
			t.Errorf("anySig collided with sendSig: got %d, want 0", got)
		}
	})

	t.Run("recv_vs_any_isolation", func(t *testing.T) {
		cache := newConversationClaimCache()
		recvSig := database.IncomingMessageSignature{
			Sender:   "client",
			Receiver: "server",
		}
		anySig := database.AnyMessageSignature{
			AgentRole:  "client",
			ServerRole: "server",
		}

		cache.SetLastClaimedID(recvSig, 10)
		if got := cache.GetLastClaimedID(anySig); got != 0 {
			t.Errorf("anySig collided with recvSig: got %d, want 0", got)
		}
	})

	t.Run("unknown_signature_type", func(t *testing.T) {
		cache := newConversationClaimCache()

		func() {
			defer func() {
				if r := recover(); r == nil {
					t.Errorf("expected panic with unknown signature type in GetLastClaimedID")
				}
			}()

			if got := cache.GetLastClaimedID("not a valid signature"); got != 0 {
				t.Errorf("got %d, want 0", got)
			}
		}()

		func() {
			defer func() {
				if r := recover(); r == nil {
					t.Errorf("expected panic with unknown signature type in  SetLastClaimedID")
				}
			}()

			cache.SetLastClaimedID("not a valid signature", 99)
		}()
	})
}
