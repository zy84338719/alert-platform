// Package httpx centralizes the outbound HTTP client construction and small
// response helpers that used to be hand-rolled per client. Every client gets
// the same TLS floor (TLS 1.2) — only sseclient set it before, the rest
// inherited whatever Go defaults the local toolchain had.
package httpx

import (
	"crypto/tls"
	"net/http"
	"strings"
	"time"
)

// NewClient builds an outbound client with the given timeout and the shared
// TLS floor.
func NewClient(timeout time.Duration) *http.Client {
	return &http.Client{
		Timeout: timeout,
		Transport: &http.Transport{
			TLSClientConfig: &tls.Config{MinVersion: tls.VersionTLS12},
		},
	}
}

// Snippet trims a response body for error messages (bounded, whitespace-
// cleaned); cap controls the truncation point per surface.
func Snippet(b []byte, cap int) string {
	s := strings.TrimSpace(string(b))
	if len(s) > cap {
		s = s[:cap]
	}
	return s
}
