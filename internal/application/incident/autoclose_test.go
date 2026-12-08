package incident

import (
	"context"
	"testing"
	"time"
)

type fakeAutoclose struct {
	called  int
	grace   time.Duration
	closed  int64
	failure error
}

func (f *fakeAutoclose) CloseResolvedIncidents(_ context.Context, grace time.Duration) (int64, error) {
	f.called++
	f.grace = grace
	return f.closed, f.failure
}

// The grace window is what protects a flapping alert: it must be passed through
// to the store unchanged, and a zero value must fall back to the default.
func TestAutoclosePassesGrace(t *testing.T) {
	fs := &fakeAutoclose{closed: 3}
	a := NewAutoclose(fs, 5*time.Minute, "", nil)
	a.RunOnce(context.Background())
	if fs.called != 1 || fs.grace != 5*time.Minute {
		t.Fatalf("want one call with 5m grace, got calls=%d grace=%v", fs.called, fs.grace)
	}

	zero := &fakeAutoclose{}
	NewAutoclose(zero, 0, "", nil).RunOnce(context.Background())
	if zero.grace != DefaultAutocloseGrace {
		t.Fatalf("zero grace must fall back to default, got %v", zero.grace)
	}
}
