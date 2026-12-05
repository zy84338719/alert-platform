package credential

import (
	"crypto/sha256"
	"encoding/hex"
	"strings"
	"testing"
)

// TestHashContract pins the persisted-credential hash format: RAW sha256 of
// the UTF-8 token bytes, lowercase hex, no salt, no domain prefix.
//
// Three surfaces depend on this exact format and must always agree:
//   - Go auth paths (source_credentials / edge_uplink_credentials lookups),
//   - docs/12's registration SQL (encode(sha256(token::bytea),'hex')),
//   - the Edge-local edge-sources.json + drill fixtures (Python hashlib).
//
// If this test ever fails after a change, do NOT update the vector: changing
// the format invalidates every stored credential and needs a migration with a
// dual-read period, not a test edit. Rationale for staying unsalted lives in
// sourcereg.TokenHash.
func TestHashContract(t *testing.T) {
	// Textbook vector: sha256("abc") — the canonical raw-sha256 check.
	const want = "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
	if got := Hash("abc"); got != want {
		t.Fatalf("Hash(%q) = %s, want raw sha256 hex %s (contract: see docs/12)", "abc", got, want)
	}
	// Cross-check against the stdlib so the test cannot drift with the impl.
	sum := sha256.Sum256([]byte("abc"))
	if hex.EncodeToString(sum[:]) != want {
		t.Fatal("stdlib sha256 disagrees with the pinned vector")
	}

	// A realistic token shape: the "aps_" prefix is part of the hashed bytes.
	const token = "aps_0123456789abcdef0123456789abcdef0123456789abcdef"
	const tokenHash = "448d98519efcb8fd47141642e9e5cb5807b5025f43c8d6657e0af359c2b0bba8"
	if got := Hash(token); got != tokenHash {
		t.Fatalf("Hash(%s) = %s, want %s", token, got, tokenHash)
	}
}

// TestHashProperties covers the cheap invariants the contract implies.
func TestHashProperties(t *testing.T) {
	h := Hash("aps_0123456789abcdef")
	if h != Hash("aps_0123456789abcdef") {
		t.Fatal("Hash is not deterministic")
	}
	if len(h) != sha256.Size*2 {
		t.Fatalf("hash length = %d, want %d hex chars", len(h), sha256.Size*2)
	}
	if h != strings.ToLower(h) {
		t.Fatalf("hash %s is not lowercase hex", h)
	}
	if Hash("aps_0123456789abcdee") == h {
		t.Fatal("distinct tokens hashed to the same value")
	}
}
