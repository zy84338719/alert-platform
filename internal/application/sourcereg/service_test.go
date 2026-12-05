package sourcereg

import "testing"

// TestTokenHashContract pins the hash the registry persists. It must equal
// the raw sha256 hex that docs/12's edge-uplink registration SQL computes
// (`encode(sha256(token::bytea),'hex')`) and that Edge-local edge-sources.json
// and the drill fixtures recompute in Python. Changing it means every stored
// source/edge credential stops authenticating — migrate, don't edit this.
func TestTokenHashContract(t *testing.T) {
	const want = "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
	if got := TokenHash("abc"); got != want {
		t.Fatalf("TokenHash(%q) = %q, want raw sha256 hex %q", "abc", got, want)
	}
}
