package core

import (
	"math"
	"sync"
	"sync/atomic"
	"time"
)

// Span volume controls (conformance/traces/span-controls.json), the same as the Java core's SpanRateLimiter and
// TraceExportPause.
const (
	// DefaultSpanRate is LOGDROP_MAX_SPANS_PER_SECOND when it is not set.
	DefaultSpanRate = 100
	// MaxSpanRate is the highest LOGDROP_MAX_SPANS_PER_SECOND.
	MaxSpanRate = 100_000
	// SpanBurstSeconds is how many seconds of the rate the bucket holds.
	SpanBurstSeconds = 60
	// MaxTraceRetryAfter is the longest Retry-After of a trace 429 the agent waits or pauses for.
	MaxTraceRetryAfter = 300 * time.Second
)

// SpanRateLimiter is LOGDROP_MAX_SPANS_PER_SECOND: a token bucket per process that holds at most SpanBurstSeconds
// seconds of the rate and starts full. Every span start takes one token; without one the span is dropped and counted.
// A rate of 0 is no limit.
type SpanRateLimiter struct {
	rate      int
	capacity  float64
	clock     func() time.Duration
	mu        sync.Mutex
	tokens    float64
	checkedAt time.Duration
	started   bool
	dropped   atomic.Int64
}

// NewSpanRateLimiter admits rate spans per second on the given monotonic clock.
func NewSpanRateLimiter(rate int, clock func() time.Duration) (*SpanRateLimiter, error) {
	if err := require(inRange(rate, 0, MaxSpanRate), "Invalid LogDrop span rate limit"); err != nil {
		return nil, err
	}
	capacity := float64(rate) * SpanBurstSeconds
	return &SpanRateLimiter{rate: rate, capacity: capacity, tokens: capacity, clock: clock}, nil
}

// Rate is the limit in spans per second; 0 is no limit.
func (l *SpanRateLimiter) Rate() int { return l.rate }

// Dropped counts the spans dropped by the limit since start.
func (l *SpanRateLimiter) Dropped() int64 { return l.dropped.Load() }

// TryAcquire reports whether a span may start now; false counts it as dropped.
func (l *SpanRateLimiter) TryAcquire() bool {
	if l.rate == 0 {
		return true
	}
	now := l.clock()
	l.mu.Lock()
	if !l.started {
		l.started = true
		l.checkedAt = now
	} else if now > l.checkedAt {
		// A clock that went backwards adds nothing and leaves the time of the previous check alone. The conversion
		// keeps the product from being fused into the sum, so every platform refills exactly like the Java core.
		refill := float64(float64(now-l.checkedAt) * (float64(l.rate) / float64(time.Second)))
		l.tokens = math.Min(l.capacity, l.tokens+refill)
		l.checkedAt = now
	}
	admitted := l.tokens >= 1
	if admitted {
		l.tokens--
	}
	l.mu.Unlock()
	if !admitted {
		l.dropped.Add(1)
	}
	return admitted
}

// TracePause is the pause LogDrop asks for with a 429 on trace export whose Retry-After is longer than the request can
// wait. While it lasts no trace request is sent: spans that start are dropped before they are recorded and counted
// here, and batches still queued are failed without a request. A later 429 can only extend it. Logs have their own
// pause.
type TracePause struct {
	clock   func() time.Duration
	mu      sync.Mutex
	until   time.Duration
	active  atomic.Bool
	dropped atomic.Int64
}

// NewTracePause pauses on the given monotonic clock.
func NewTracePause(clock func() time.Duration) *TracePause { return &TracePause{clock: clock} }

// Paused reports a running pause.
func (p *TracePause) Paused() bool {
	if !p.active.Load() {
		return false
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.clock() < p.until {
		return true
	}
	p.active.Store(false)
	return false
}

// Dropping reports a running pause and counts one span dropped because of it.
func (p *TracePause) Dropping() bool {
	if !p.Paused() {
		return false
	}
	p.dropped.Add(1)
	return true
}

// Dropped counts the spans dropped at their start while paused, since start.
func (p *TracePause) Dropped() int64 { return p.dropped.Load() }

// PauseFor pauses for d (at most MaxTraceRetryAfter) from now; it never shortens a pause that is running.
func (p *TracePause) PauseFor(d time.Duration) {
	if d <= 0 {
		return
	}
	d = min(d, MaxTraceRetryAfter)
	p.mu.Lock()
	defer p.mu.Unlock()
	if next := p.clock() + d; !p.active.Load() || next > p.until {
		p.until = next
	}
	p.active.Store(true)
}
