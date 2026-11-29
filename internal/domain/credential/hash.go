// Package credential is the stdlib-only one-way token form shared by every
// credential surface: the source registry, platform authn and the edge local
// registry. One hash algorithm — if it ever changes (e.g. salted/HMAC), all
// surfaces move together instead of drifting apart.
package credential

import (
	"crypto/sha256"
	"encoding/hex"
)

// Hash returns the hex sha256 of the material. Callers own salting (authn
// prefixes its domain-separation salt; the source registry hashes the raw
// token — its stored form predates this helper and must stay byte-compatible).
func Hash(token string) string {
	sum := sha256.Sum256([]byte(token))
	return hex.EncodeToString(sum[:])
}
