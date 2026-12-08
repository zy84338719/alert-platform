package console

import (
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
