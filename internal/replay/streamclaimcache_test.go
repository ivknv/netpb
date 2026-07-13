package replay

import (
	"testing"

	"github.com/ivknv/netpb/pkg/database"
)

func TestStreamClaimCache(t *testing.T) {
	t.Run("set_and_get_send_signature", func(t *testing.T) {
		cache := newStreamClaimCache()
		sig := database.OutgoingMessageSignature{
			HashSoFar: "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa0",
		}

		cache.SetLastClaimedID(sig, 42)
		if got := cache.GetLastClaimedID(sig); got != 42 {
			t.Errorf("got %d, want 42", got)
		}
	})

	t.Run("set_and_get_recv_signature", func(t *testing.T) {
		cache := newStreamClaimCache()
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
		cache := newStreamClaimCache()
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
		cache := newStreamClaimCache()
		sig := database.OutgoingMessageSignature{
			HashSoFar: "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa0",
		}

		cache.SetLastClaimedID(sig, 10)
		cache.SetLastClaimedID(sig, 20)
		if got := cache.GetLastClaimedID(sig); got != 20 {
			t.Errorf("got %d, want 20", got)
		}
	})

	t.Run("get_returns_0_for_unset_key", func(t *testing.T) {
		cache := newStreamClaimCache()
		setSig := database.OutgoingMessageSignature{
			HashSoFar: "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa0",
		}
		querySig := database.OutgoingMessageSignature{
			HashSoFar: "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb0",
		}

		cache.SetLastClaimedID(setSig, 42)
		if got := cache.GetLastClaimedID(querySig); got != 0 {
			t.Errorf("got %d, want 0", got)
		}
	})

	t.Run("different_hashes_no_collision", func(t *testing.T) {
		cache := newStreamClaimCache()
		sigA := database.OutgoingMessageSignature{
			HashSoFar: "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa0",
		}
		sigB := database.OutgoingMessageSignature{
			HashSoFar: "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb0",
		}

		cache.SetLastClaimedID(sigA, 10)
		if got := cache.GetLastClaimedID(sigB); got != 0 {
			t.Errorf("sigB collided with sigA: got %d, want 0", got)
		}
	})

	t.Run("send_vs_recv_isolation", func(t *testing.T) {
		cache := newStreamClaimCache()
		sendSig := database.OutgoingMessageSignature{
			HashSoFar:    "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa0",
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

	t.Run("recv_vs_any_isolation", func(t *testing.T) {
		cache := newStreamClaimCache()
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
		cache := newStreamClaimCache()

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
