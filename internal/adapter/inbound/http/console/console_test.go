package console

import (
	"io/fs"
	"net/http"
	"regexp"
	"strings"
	"testing"

	"github.com/cloudwego/hertz/pkg/app/server"
	"github.com/cloudwego/hertz/pkg/common/ut"
)

// The node origin is what operators type into a browser; it must land on the
// console shell instead of a bare 404.
func TestRootRedirectsToConsole(t *testing.T) {
	h := server.New()
	Register(h)

	w := ut.PerformRequest(h.Engine, "GET", "/", nil)
	if w.Code != 302 {
		t.Fatalf("GET / = %d, want 302", w.Code)
	}
	if loc := string(w.Header().Peek("Location")); loc != "/console" {
		t.Fatalf("Location = %q, want /console", loc)
	}
}

// The console shell itself stays served (and unauthenticated — static only).
func TestConsoleShellServed(t *testing.T) {
	h := server.New()
	Register(h)

	w := ut.PerformRequest(h.Engine, "GET", "/console", nil)
	if w.Code != 200 {
		t.Fatalf("GET /console = %d, want 200", w.Code)
	}
	if body := w.Body.String(); len(body) == 0 {
		t.Fatal("console shell must not be empty")
	}
}

// scriptTagRe matches every opening <script ...> tag in the shell, whether it
// carries a src attribute or not.
var scriptTagRe = regexp.MustCompile(`(?s)<script\b[^>]*>`)

// The platform CSP is script-src 'self' (internal/infrastructure/platform/
// security.go). An inline <script> in the shell is therefore silently dropped
// by the browser: no error, the code just never runs. That is exactly how the
// theme bootstrap broke in production — the saved theme was ignored on every
// reload and dark-mode operators saw the white flash the script exists to
// prevent. Keep every script in the shell an external same-origin file.
func TestShellHasNoInlineScript(t *testing.T) {
	shell, err := fs.ReadFile(files, "index.html")
	if err != nil {
		t.Fatalf("read index.html: %v", err)
	}
	for _, m := range scriptTagRe.FindAllStringSubmatch(string(shell), -1) {
		if !strings.Contains(m[0], "src=") {
			t.Fatalf("inline <script> in index.html is blocked by CSP script-src 'self'; move it to a same-origin file:\n%s", m[0])
		}
	}
}

// theme.js must be served (a 404 would make the shell fall back to whatever
// data-theme the HTML hard-codes) and must still be the pre-paint bootstrap.
func TestThemeBootstrapServed(t *testing.T) {
	h := server.New()
	Register(h)

	w := ut.PerformRequest(h.Engine, "GET", "/console/theme.js", nil)
	if w.Code != 200 {
		t.Fatalf("GET /console/theme.js = %d, want 200", w.Code)
	}
	ct := string(w.Header().Peek("Content-Type"))
	if !strings.Contains(ct, "javascript") {
		t.Fatalf("Content-Type = %q, want javascript", ct)
	}
	body := w.Body.String()
	for _, want := range []string{"ap_theme", "prefers-color-scheme", "data-theme"} {
		if !strings.Contains(body, want) {
			t.Fatalf("theme.js lost %q — the pre-paint contract is broken", want)
		}
	}
}

// The console is embedded, so its bytes are fixed for the life of the process:
// preparing gzip once at startup is free per request. Measured on the 43
// cluster, app.js used to cross the wire at its full 84 KB on every load.
func TestAssetsAreCompressed(t *testing.T) {
	h := server.New()
	Register(h)

	plain := ut.PerformRequest(h.Engine, "GET", "/console/app.js", nil)
	if plain.Code != http.StatusOK {
		t.Fatalf("plain GET = %d, want 200", plain.Code)
	}
	gz := ut.PerformRequest(h.Engine, "GET", "/console/app.js", nil,
		ut.Header{Key: "Accept-Encoding", Value: "gzip, deflate, br"})
	if got := string(gz.Header().Peek("Content-Encoding")); got != "gzip" {
		t.Fatalf("Content-Encoding = %q, want gzip", got)
	}
	if gz.Body.Len() >= plain.Body.Len() {
		t.Fatalf("gzip body %d bytes is not smaller than raw %d", gz.Body.Len(), plain.Body.Len())
	}
	if got := string(gz.Header().Peek("Vary")); got != "Accept-Encoding" {
		t.Fatalf("Vary = %q, want Accept-Encoding (a shared cache must not mix the two forms)", got)
	}
	// A client that explicitly refuses gzip must get the raw bytes.
	refused := ut.PerformRequest(h.Engine, "GET", "/console/app.js", nil,
		ut.Header{Key: "Accept-Encoding", Value: "gzip;q=0"})
	if got := string(refused.Header().Peek("Content-Encoding")); got != "" {
		t.Fatalf("gzip;q=0 got Content-Encoding %q, want none", got)
	}
}

// Revalidation is what makes the asset cacheable without risking a stale build:
// same bytes answer 304, a new build has a different ETag and answers 200.
func TestAssetsRevalidateWithETag(t *testing.T) {
	h := server.New()
	Register(h)

	first := ut.PerformRequest(h.Engine, "GET", "/console/app.js", nil)
	etag := string(first.Header().Peek("ETag"))
	if etag == "" {
		t.Fatal("no ETag on a console asset")
	}
	if cc := string(first.Header().Peek("Cache-Control")); cc != "no-cache" {
		t.Fatalf("Cache-Control = %q, want no-cache (must revalidate, may be reused)", cc)
	}

	again := ut.PerformRequest(h.Engine, "GET", "/console/app.js", nil,
		ut.Header{Key: "If-None-Match", Value: etag})
	if again.Code != http.StatusNotModified {
		t.Fatalf("If-None-Match = %d, want 304", again.Code)
	}
	if again.Body.Len() != 0 {
		t.Fatalf("304 carried %d body bytes, want 0", again.Body.Len())
	}

	stale := ut.PerformRequest(h.Engine, "GET", "/console/app.js", nil,
		ut.Header{Key: "If-None-Match", Value: "\"0000000000000000\""})
	if stale.Code != http.StatusOK {
		t.Fatalf("stale ETag = %d, want 200 with fresh bytes", stale.Code)
	}
}

// The shell names the assets, so it alone must stay uncacheable; everything else
// can revalidate.
func TestShellIsNeverCached(t *testing.T) {
	h := server.New()
	Register(h)

	w := ut.PerformRequest(h.Engine, "GET", "/console", nil)
	if cc := string(w.Header().Peek("Cache-Control")); cc != "no-store" {
		t.Fatalf("shell Cache-Control = %q, want no-store", cc)
	}
}

// CSP is script-src 'self', which drops inline event-handler ATTRIBUTES too: the
// attribute stays in the DOM, is never compiled, and the click does nothing —
// silently. Seven operator actions (silence revoke, route/channel toggles,
// rollout preview/rollback/promote, quality rollup) were dead in production for
// exactly this reason. Actions are declared as data-act and dispatched from one
// delegated listener, so this test can forbid the pattern outright.
func TestNoInlineEventHandlers(t *testing.T) {
	for _, name := range []string{"index.html", "app.js"} {
		data, err := fs.ReadFile(files, name)
		if err != nil {
			t.Fatalf("read %s: %v", name, err)
		}
		if m := inlineHandlerRe.FindString(string(data)); m != "" {
			t.Fatalf("%s contains an inline event handler (blocked by CSP script-src 'self'); declare it as data-act instead: %q", name, m)
		}
	}
}

// Attribute form only: el.onclick = fn (a DOM property assignment) is allowed and
// used throughout.
var inlineHandlerRe = regexp.MustCompile("(?i)\\s(on(click|change|submit|input|dblclick|load|error))\\s*=\\s*[\"']")
