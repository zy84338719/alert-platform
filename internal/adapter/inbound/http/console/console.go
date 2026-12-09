// Package console embeds the dependency-free static console (NOTI-004) into
// the alert-api binary: no node toolchain, no external asset fetch. The Vue3
// console replaces it when the frontend team onboards — the API surface it
// consumes is already IDL-versioned.
package console

import (
	"bytes"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"embed"
	"encoding/hex"
	"io/fs"
	"net/http"
	"strings"

	"github.com/cloudwego/hertz/pkg/app"
	"github.com/cloudwego/hertz/pkg/app/server"
)

//go:embed index.html app.js theme.js style.css
var files embed.FS

// asset is one embedded console file prepared once at startup: the two transfer
// forms plus the identity used for revalidation.
//
// WHY prepare at startup: the console is embedded, so its bytes never change
// while the process runs. Compressing on every request would spend CPU per
// load for no benefit, and hashing per request would defeat the point of a
// stable ETag. Serving app.js uncompressed (84 KB) was measured on the 43
// cluster; gzip brings it to roughly a quarter of that.
type asset struct {
	contentType string
	raw         []byte
	gz          []byte
	etag        string
}

// consoleFiles is both the embed set and the served route list — one list, so a
// file can never be embedded but unroutable.
var consoleFiles = []string{"index.html", "app.js", "theme.js", "style.css"}

var assets = mustPrepareAssets()

func mustPrepareAssets() map[string]*asset {
	out := make(map[string]*asset, len(consoleFiles))
	for _, name := range consoleFiles {
		data, err := fs.ReadFile(files, name)
		if err != nil {
			panic("console embed: " + name + ": " + err.Error())
		}
		var buf bytes.Buffer
		zw, err := gzip.NewWriterLevel(&buf, gzip.BestCompression)
		if err != nil {
			panic("console gzip: " + err.Error())
		}
		if _, err := zw.Write(data); err != nil {
			panic("console gzip " + name + ": " + err.Error())
		}
		if err := zw.Close(); err != nil {
			panic("console gzip " + name + ": " + err.Error())
		}
		sum := sha256.Sum256(data)
		out[name] = &asset{
			contentType: contentTypeOf(name),
			raw:         data,
			gz:          buf.Bytes(),
			etag:        "\"" + hex.EncodeToString(sum[:8]) + "\"",
		}
	}
	return out
}

func contentTypeOf(name string) string {
	switch {
	case strings.HasSuffix(name, ".html"):
		return "text/html; charset=utf-8"
	case strings.HasSuffix(name, ".css"):
		return "text/css; charset=utf-8"
	case strings.HasSuffix(name, ".js"):
		return "application/javascript; charset=utf-8"
	default:
		return "application/octet-stream"
	}
}

// Register mounts the console at /console (unauthenticated: static shell
// only — every data call carries the platform bearer token).
func Register(h *server.Hertz) {
	// Operators open the node origin (NodePort / ingress root), not "/console":
	// a bare "/" answering 404 reads as "the platform is down" (seen on the 43
	// cluster). Redirect the root to the console shell so the address people
	// actually type works.
	h.GET("/", func(ctx context.Context, c *app.RequestContext) {
		c.Redirect(http.StatusFound, []byte("/console"))
	})
	h.GET("/console", func(ctx context.Context, c *app.RequestContext) {
		serve(c, "index.html")
	})
	h.GET("/console/:file", func(ctx context.Context, c *app.RequestContext) {
		serve(c, c.Param("file"))
	})
}

func serve(c *app.RequestContext, name string) {
	// No path traversal: embed.FS has no parent, but keep the guard for
	// clarity — names come from the route parameter.
	if name == "" || name != sanitize(name) {
		c.String(http.StatusBadRequest, "bad file")
		return
	}
	a := assets[name]
	if a == nil {
		c.String(http.StatusNotFound, "not found")
		return
	}

	c.Header("ETag", a.etag)
	if name == "index.html" {
		// The shell must always match the running binary: it is the only file
		// that names the others, so a stale copy would pair old references with
		// new bytes.
		c.Header("Cache-Control", "no-store")
	} else {
		// Assets are content-addressed by their ETag, so revalidation is both
		// cheap and safe: unchanged bytes answer 304, and a new build answers
		// 200 with the new bytes. no-store here made every reload re-download
		// all 112 KB.
		c.Header("Cache-Control", "no-cache")
	}
	if etagMatches(string(c.GetHeader("If-None-Match")), a.etag) {
		c.SetStatusCode(http.StatusNotModified)
		return
	}

	c.Header("Vary", "Accept-Encoding")
	if len(a.gz) < len(a.raw) && acceptsGzip(string(c.GetHeader("Accept-Encoding"))) {
		c.Header("Content-Encoding", "gzip")
		c.Data(http.StatusOK, a.contentType, a.gz)
		return
	}
	c.Data(http.StatusOK, a.contentType, a.raw)
}

// etagMatches implements If-None-Match (§RFC 9110): "*", a comma-separated
// list, and the weak "W/" prefix all match the same entity.
func etagMatches(header, etag string) bool {
	header = strings.TrimSpace(header)
	if header == "" {
		return false
	}
	if header == "*" {
		return true
	}
	for _, part := range strings.Split(header, ",") {
		part = strings.TrimSpace(part)
		part = strings.TrimPrefix(part, "W/")
		if part == etag {
			return true
		}
	}
	return false
}

// acceptsGzip reports whether gzip is acceptable (q=0 means the client refuses
// it even though the token is present).
func acceptsGzip(header string) bool {
	for _, part := range strings.Split(strings.ToLower(header), ",") {
		part = strings.TrimSpace(part)
		if q := strings.Index(part, ";q=0"); q >= 0 && strings.HasPrefix(part, "gzip") {
			return false
		}
		if part == "gzip" || strings.HasPrefix(part, "gzip;") {
			return true
		}
	}
	return false
}

func sanitize(name string) string {
	for _, r := range name {
		if r == '/' || r == '\\' {
			return ""
		}
	}
	return name
}
