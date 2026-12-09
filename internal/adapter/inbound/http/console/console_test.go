package console

import (
	"io/fs"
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
