// Package httputil holds helpers shared by the inbound HTTP surfaces (the v1
// platform API and the edge gateway) — bearer extraction used to live in two
// byte-identical copies.
package httputil

import (
	"strings"

	"github.com/cloudwego/hertz/pkg/app"
)

// BearerToken extracts the Authorization: Bearer value.
func BearerToken(c *app.RequestContext) string {
	auth := string(c.GetHeader("Authorization"))
	if v, ok := strings.CutPrefix(auth, "Bearer "); ok {
		return strings.TrimSpace(v)
	}
	return ""
}
