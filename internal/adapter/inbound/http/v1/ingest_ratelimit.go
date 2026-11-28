package v1

import (
	"context"
	"math"
	"net/http"
	"strconv"
	"sync"
	"time"

	"github.com/cloudwego/hertz/pkg/app"
	mw "github.com/oekit/middleware"
	ekiterrors "github.com/oekit/pkg/errors"

	"github.com/example/alert-platform/internal/application/ingest"
)

// Ingest rate limiting (AUD-016): a single noisy/compromised source must not
// be able to saturate the API and its auth path. The bucket key is the
// SERVER-DERIVED identity (tenant|source from the credential, or the edge
// identity), falling back to the client IP only for unauthenticated noise.
type ingestBucket struct {
	tokens float64
	last   time.Time
}

// limiterShardCount splits the key space so concurrent pushes do not
// serialize on a single mutex (P11 throughput work): each request takes only
// its shard's lock, and deny-path sweeping touches one shard. The count is
// fixed — shards are cheap (two words + a map header) and a resize would
// rehash live buckets.
const limiterShardCount = 16

// limiterShard is one slice of the limiter's key space.
type limiterShard struct {
	mu        sync.Mutex
	buckets   map[string]*ingestBucket
	lastSweep time.Time
}

// IngestLimiter is a sharded per-key token bucket with lazy eviction.
// rate/burst are immutable after construction; Allow only locks the shard
// the key hashes to.
type IngestLimiter struct {
	rate   float64 // tokens per second
	burst  float64
	shards [limiterShardCount]limiterShard
	now    func() time.Time
}

// NewIngestLimiter builds a limiter. rate <= 0 disables limiting (nil is also
// accepted by SetIngestLimiter and by the middleware).
func NewIngestLimiter(rate, burst float64) *IngestLimiter {
	if burst < 1 {
		burst = 1
	}
	l := &IngestLimiter{rate: rate, burst: burst, now: time.Now}
	for i := range l.shards {
		l.shards[i].buckets = map[string]*ingestBucket{}
	}
	return l
}

// shardIndex is allocation-free FNV-1a over the key (hash/fnv's writer would
// allocate per call on this hot path).
func shardIndex(key string) uint32 {
	const (
		offset32 = 2166136261
		prime32  = 16777619
	)
	h := uint32(offset32)
	for i := 0; i < len(key); i++ {
		h ^= uint32(key[i])
		h *= prime32
	}
	return h % limiterShardCount
}

// Allow consumes one token for key. The second return is the suggested
// Retry-After (rounded up to whole seconds, minimum 1).
func (l *IngestLimiter) Allow(key string) (bool, time.Duration) {
	if l.rate <= 0 {
		return true, 0
	}
	s := &l.shards[shardIndex(key)]
	s.mu.Lock()
	defer s.mu.Unlock()
	now := l.now()
	b := s.buckets[key]
	if b == nil {
		b = &ingestBucket{tokens: l.burst, last: now}
		s.buckets[key] = b
	}
	elapsed := now.Sub(b.last).Seconds()
	if elapsed > 0 {
		b.tokens = math.Min(l.burst, b.tokens+elapsed*l.rate)
		b.last = now
	}
	if b.tokens >= 1 {
		b.tokens--
		return true, 0
	}
	missing := 1 - b.tokens
	wait := time.Duration(missing / l.rate * float64(time.Second))
	if wait < time.Second {
		wait = time.Second
	}
	l.sweep(s, now)
	return false, wait
}

// sweep drops buckets that have been idle long enough to be full again. It
// runs at most once a minute per shard and only while denying, so the hot
// path stays a map lookup.
func (l *IngestLimiter) sweep(s *limiterShard, now time.Time) {
	if now.Sub(s.lastSweep) < time.Minute {
		return
	}
	s.lastSweep = now
	idle := time.Duration(l.burst/l.rate*float64(time.Second)) * 2
	if idle < time.Minute {
		idle = time.Minute
	}
	for k, b := range s.buckets {
		if now.Sub(b.last) > idle {
			delete(s.buckets, k)
		}
	}
}

var ingestLimiter *IngestLimiter

// SetIngestLimiter binds the process-wide ingest limiter (cmd wiring/tests).
func SetIngestLimiter(l *IngestLimiter) { ingestLimiter = l }

// IngestRateLimit rejects over-budget pushes with 429. It must run AFTER
// IngestAuthMiddleware so the bucket key is the authenticated identity.
func IngestRateLimit() app.HandlerFunc {
	return func(ctx context.Context, c *app.RequestContext) {
		l := ingestLimiter
		if l == nil {
			c.Next(ctx)
			return
		}
		key := ""
		if src := authenticatedSource(c); src != nil {
			key = src.TenantID + "|source:" + src.SourceID
		} else if ident := authenticatedEdge(c); ident != nil {
			key = ident.TenantID + "|edge:" + ident.EdgeID
		} else {
			key = c.ClientIP()
		}
		ok, wait := l.Allow(key)
		if ok {
			c.Next(ctx)
			return
		}
		secs := int(wait / time.Second)
		if secs < 1 {
			secs = 1
		}
		c.Header("Retry-After", strconv.Itoa(secs))
		ingest.RecordRejected("rate_limited")
		mw.Fail(ctx, c, ekiterrors.NewBizErrorWithStatus(42901, http.StatusTooManyRequests,
			"ingest rate limit exceeded; retry later"))
	}
}
