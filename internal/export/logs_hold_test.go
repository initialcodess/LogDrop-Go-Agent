package export

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/initialcodess/LogDrop-Go-Agent/internal/diag"
	"github.com/initialcodess/LogDrop-Go-Agent/internal/otlptest"
)

var unavailable = Attempt{Status: 503, Error: CredentialValidationUnavailable}

// holdTransport answers with the queued attempts, then with then (200 when zero); it keeps the accepted bodies and
// the time of every request. With gate, the first request waits until gate is closed.
type holdTransport struct {
	mu       sync.Mutex
	answers  []Attempt
	then     Attempt
	gate     chan struct{}
	times    []time.Time
	accepted [][]byte
}

func (h *holdTransport) Send(body []byte, _ string) Attempt {
	h.mu.Lock()
	gate := h.gate
	h.gate = nil
	h.mu.Unlock()
	if gate != nil {
		<-gate
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	h.times = append(h.times, time.Now())
	answer := h.then
	if len(h.answers) > 0 {
		answer, h.answers = h.answers[0], h.answers[1:]
	}
	if answer.Status == 0 {
		answer.Status = 200
	}
	if answer.Status == 200 {
		h.accepted = append(h.accepted, body)
	}
	return answer
}

func (h *holdTransport) Close() {}

func (h *holdTransport) set(then Attempt) {
	h.mu.Lock()
	h.then = then
	h.mu.Unlock()
}

func (h *holdTransport) requests() int {
	h.mu.Lock()
	defer h.mu.Unlock()
	return len(h.times)
}

func (h *holdTransport) gaps() []time.Duration {
	h.mu.Lock()
	defer h.mu.Unlock()
	var out []time.Duration
	for i := 1; i < len(h.times); i++ {
		out = append(out, h.times[i].Sub(h.times[i-1]))
	}
	return out
}

func (h *holdTransport) delivered(t *testing.T) []otlptest.LogRecord {
	t.Helper()
	h.mu.Lock()
	defer h.mu.Unlock()
	var out []otlptest.LogRecord
	for _, b := range h.accepted {
		request, err := otlptest.DecodeLogs(b)
		if err != nil {
			t.Fatal(err)
		}
		out = append(out, request.Records...)
	}
	return out
}

func bodies(records []otlptest.LogRecord) string {
	var out []string
	for _, r := range records {
		out = append(out, r.Body)
	}
	return strings.Join(out, ",")
}

// newHoldLogs uses short hold waits (30 ms, then 30, 60, 120, 240 ms) unless options set others.
func newHoldLogs(t *testing.T, transport Transport, clock *fakeClock, options LogPipelineOptions) *LogPipeline {
	t.Helper()
	options.Clock = clock.clock
	if options.Retry == nil {
		options.Retry = NewRetrySchedule(nil, func() float64 { return 0.002 }, 0)
	}
	if options.HoldFirstWait == 0 {
		options.HoldFirstWait = 30 * time.Millisecond
	}
	if options.HoldSteps == nil {
		options.HoldSteps = []time.Duration{30 * time.Millisecond, 60 * time.Millisecond, 120 * time.Millisecond, 240 * time.Millisecond}
	}
	p := NewLogPipeline(transport, FixedKey("ldtk_logs"), diag.New(func(string) {}, nil), "gzip", time.Second, time.Hour,
		nil, options)
	t.Cleanup(func() { p.Shutdown(time.Second) })
	return p
}

func TestLogHoldDelays(t *testing.T) {
	p := NewLogPipeline(&holdTransport{}, FixedKey("k"), diag.New(func(string) {}, nil), "gzip", time.Second, time.Hour,
		nil, LogPipelineOptions{})
	defer p.Shutdown(time.Second)
	first := map[string]time.Duration{"": 5 * time.Second, "abc": 5 * time.Second, "-3": 5 * time.Second,
		"7": 7 * time.Second, " 12 ": 12 * time.Second, "0": 0, "45": 45 * time.Second}
	for value, want := range first {
		if got := p.holdDelay(1, value); got != want {
			t.Errorf("first wait with Retry-After %q: %v, want %v", value, got, want)
		}
	}
	for failures, want := range map[int]time.Duration{2: 5 * time.Second, 3: 10 * time.Second, 4: 20 * time.Second,
		5: 40 * time.Second, 6: 40 * time.Second, 9: 40 * time.Second} {
		if got := p.holdDelay(failures, "1"); got != want {
			t.Errorf("wait after 503 number %d: %v, want %v", failures, got, want)
		}
	}
	if LogHoldLimit != 2*time.Minute || CredentialValidationUnavailable != "credential_validation_unavailable" {
		t.Fatal("contract values changed")
	}
}

// The round is kept and sent again; the same records arrive once.
func TestLog503UnavailableKeepsTheRound(t *testing.T) {
	transport := &holdTransport{answers: []Attempt{unavailable, unavailable}}
	p := newHoldLogs(t, transport, &fakeClock{}, LogPipelineOptions{})
	for _, b := range []string{"a", "b", "c"} {
		emit(p, b)
	}
	if !p.Flush(5 * time.Second) {
		t.Fatal("flush")
	}
	if got := bodies(transport.delivered(t)); got != "a,b,c" || transport.requests() != 3 {
		t.Fatalf("delivered %q in %d requests", got, transport.requests())
	}
	if p.Exported() != 3 || p.Dropped() != 0 || p.Failed() != 0 || p.Pending() != 0 {
		t.Fatalf("exported %d dropped %d failed %d pending %d", p.Exported(), p.Dropped(), p.Failed(), p.Pending())
	}
}

func TestLog503UnavailableWaitsRetryAfter(t *testing.T) {
	transport := &holdTransport{answers: []Attempt{{Status: 503, Error: CredentialValidationUnavailable, RetryAfter: "1"}}}
	p := newHoldLogs(t, transport, &fakeClock{}, LogPipelineOptions{})
	emit(p, "a")
	if !p.Flush(5 * time.Second) {
		t.Fatal("flush")
	}
	if gaps := transport.gaps(); len(gaps) != 1 || gaps[0] < 950*time.Millisecond || gaps[0] > 2*time.Second {
		t.Fatalf("gaps %v, want Retry-After 1 s", gaps)
	}
}

// Without Retry-After the first wait is 5 s (real time, the default options).
func TestLog503UnavailableWithoutRetryAfterWaitsFiveSeconds(t *testing.T) {
	transport := &holdTransport{answers: []Attempt{unavailable}}
	clock := &fakeClock{}
	p := NewLogPipeline(transport, FixedKey("ldtk_logs"), diag.New(func(string) {}, nil), "gzip", time.Second, time.Hour,
		nil, LogPipelineOptions{Clock: clock.clock})
	defer p.Shutdown(time.Second)
	emit(p, "a")
	if !p.Flush(10 * time.Second) {
		t.Fatal("flush")
	}
	if gaps := transport.gaps(); len(gaps) != 1 || gaps[0] < 4950*time.Millisecond || gaps[0] > 6*time.Second {
		t.Fatalf("gaps %v, want 5 s", gaps)
	}
	if p.Exported() != 1 || p.Dropped() != 0 {
		t.Fatalf("exported %d dropped %d", p.Exported(), p.Dropped())
	}
}

// After the hold limit the round is dropped; the next record reports its records and the counts they carried.
func TestLog503UnavailableGivesUpAfterTheLimit(t *testing.T) {
	transport := &holdTransport{then: unavailable}
	clock := &fakeClock{}
	p := newHoldLogs(t, transport, clock, LogPipelineOptions{HoldLimit: 200 * time.Millisecond})
	for range 202 {
		emit(p, "x")
	}
	clock.advance(time.Second)
	emit(p, "carrier") // carries the 2 rate-limited records
	start := time.Now()
	if !p.Flush(5 * time.Second) {
		t.Fatal("flush")
	}
	if elapsed := time.Since(start); elapsed < 190*time.Millisecond {
		t.Fatalf("gave up after %v", elapsed)
	}
	// 0, 30, 60, 120 ms, then the last attempt at the limit (200 ms).
	if transport.requests() != 5 || p.Dropped() != 2+201 || p.Failed() != 201 || p.Exported() != 0 || p.Pending() != 0 {
		t.Fatalf("requests %d dropped %d failed %d exported %d pending %d", transport.requests(), p.Dropped(), p.Failed(),
			p.Exported(), p.Pending())
	}
	transport.set(Attempt{Status: 200})
	clock.advance(time.Second)
	emit(p, "next")
	p.Flush(5 * time.Second)
	records := transport.delivered(t)
	if len(records) != 1 || records[0].Body != "next" || records[0].Attributes["logdrop.dropped_records"] != int64(203) {
		t.Fatalf("next round %+v", records)
	}
}

// While a round waits nothing else is sent; records keep queuing and go in the next round.
func TestLog503UnavailableSendsNothingWhileWaiting(t *testing.T) {
	transport := &holdTransport{answers: []Attempt{unavailable}}
	p := newHoldLogs(t, transport, &fakeClock{}, LogPipelineOptions{HoldFirstWait: 400 * time.Millisecond})
	emit(p, "a")
	if p.Flush(50 * time.Millisecond) {
		t.Fatal("flush finished while the round is kept")
	}
	emit(p, "b")
	if p.Flush(100*time.Millisecond) || transport.requests() != 1 || p.Pending() != 2 {
		t.Fatalf("requests %d pending %d during the wait", transport.requests(), p.Pending())
	}
	if !p.Flush(5 * time.Second) {
		t.Fatal("flush")
	}
	transport.mu.Lock()
	accepted := len(transport.accepted)
	transport.mu.Unlock()
	if transport.requests() != 3 || accepted != 2 || bodies(transport.delivered(t)) != "a,b" {
		t.Fatalf("%d requests, delivered %q", transport.requests(), bodies(transport.delivered(t)))
	}
}

// The kept records count against the queue bound; what does not fit is dropped and reported.
func TestLog503UnavailableKeepsTheQueueBound(t *testing.T) {
	transport := &holdTransport{answers: []Attempt{unavailable}}
	p := newHoldLogs(t, transport, &fakeClock{}, LogPipelineOptions{QueueSize: 5, HoldFirstWait: 300 * time.Millisecond})
	for _, b := range []string{"a", "b", "c"} {
		emit(p, b)
	}
	p.Flush(50 * time.Millisecond)
	for _, b := range []string{"d", "e", "f", "g"} {
		emit(p, b)
	}
	if p.Dropped() != 2 || p.Pending() != 5 {
		t.Fatalf("dropped %d pending %d", p.Dropped(), p.Pending())
	}
	if !p.Flush(5 * time.Second) {
		t.Fatal("flush")
	}
	emit(p, "next")
	p.Flush(5 * time.Second)
	records := transport.delivered(t)
	if bodies(records) != "a,b,c,d,e,next" || records[5].Attributes["logdrop.dropped_records"] != int64(2) {
		t.Fatalf("delivered %q, last %v", bodies(records), records[len(records)-1].Attributes)
	}
}

// Records queued while the first attempt was in flight beyond the bound (the newest) are dropped when it is kept.
func TestLog503UnavailableTrimsTheQueueWhenKept(t *testing.T) {
	gate := make(chan struct{})
	transport := &holdTransport{answers: []Attempt{unavailable}, gate: gate}
	p := newHoldLogs(t, transport, &fakeClock{}, LogPipelineOptions{QueueSize: 5})
	for _, b := range []string{"a", "b", "c"} {
		emit(p, b)
	}
	flushed := make(chan bool)
	go func() { flushed <- p.Flush(5 * time.Second) }()
	for !inFlight(p, 3) {
		time.Sleep(time.Millisecond)
	}
	for _, b := range []string{"d", "e", "f", "g", "h"} {
		emit(p, b)
	}
	close(gate)
	if !<-flushed {
		t.Fatal("flush")
	}
	emit(p, "next")
	p.Flush(5 * time.Second)
	records := transport.delivered(t)
	if bodies(records) != "a,b,c,d,e,next" || p.Dropped() != 3 || records[5].Attributes["logdrop.dropped_records"] != int64(3) {
		t.Fatalf("delivered %q dropped %d", bodies(records), p.Dropped())
	}
}

// inFlight reports n records taken from the queue for a request.
func inFlight(p *LogPipeline, n int64) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	return len(p.records) == 0 && p.pending.Load() == n
}

// Every other 5xx answer keeps its handling: the trace exporter's short retries, then dropped.
func TestLogOther5xxAnswersAreUnchanged(t *testing.T) {
	for _, answer := range []Attempt{{Status: 503, Error: "project_busy"}, {Status: 503}, {Status: 502}, {Status: 504},
		{Status: 500, Error: CredentialValidationUnavailable}} {
		t.Run(fmt.Sprintf("%d-%s", answer.Status, answer.Error), func(t *testing.T) {
			transport := &holdTransport{then: answer}
			p := newHoldLogs(t, transport, &fakeClock{}, LogPipelineOptions{HoldFirstWait: time.Hour})
			emit(p, "a")
			if !p.Flush(5 * time.Second) {
				t.Fatal("flush")
			}
			want := 1
			if RetriedAnswer(answer.Status) {
				want = AnswerMaxAttempts
			}
			if transport.requests() != want || p.Failed() != 1 || p.Dropped() != 1 || p.Pending() != 0 || p.held != nil {
				t.Fatalf("requests %d failed %d dropped %d pending %d", transport.requests(), p.Failed(), p.Dropped(), p.Pending())
			}
			// One such answer and then 200: delivered by the short retry, as before.
			transport.set(Attempt{Status: 200})
			transport.mu.Lock()
			transport.answers = []Attempt{answer}
			transport.mu.Unlock()
			emit(p, "b")
			p.Flush(5 * time.Second)
			if RetriedAnswer(answer.Status) && p.Exported() != 1 {
				t.Fatalf("exported %d", p.Exported())
			}
		})
	}
}

// Shutdown during the wait makes one last attempt and then drops and counts the round.
func TestLog503UnavailableAtShutdown(t *testing.T) {
	transport := &holdTransport{then: unavailable}
	p := newHoldLogs(t, transport, &fakeClock{}, LogPipelineOptions{HoldFirstWait: time.Hour})
	emit(p, "a")
	emit(p, "b")
	p.Flush(50 * time.Millisecond)
	start := time.Now()
	p.Shutdown(2 * time.Second)
	if time.Since(start) > time.Second || transport.requests() != 2 || p.Dropped() != 2 || p.Failed() != 2 || p.Pending() != 0 {
		t.Fatalf("requests %d dropped %d pending %d after %v", transport.requests(), p.Dropped(), p.Pending(), time.Since(start))
	}
}

// Records lost on a 400 or beyond a round's 4 requests give back the counts they carried.
func TestLogLostRecordsReportTheirCarriedCounts(t *testing.T) {
	t.Run("400", func(t *testing.T) {
		transport := &holdTransport{answers: []Attempt{{Status: 400}}}
		p := newHoldLogs(t, transport, &fakeClock{}, LogPipelineOptions{})
		p.drop(4)
		emit(p, "carrier")
		p.Flush(5 * time.Second)
		emit(p, "next")
		p.Flush(5 * time.Second)
		records := transport.delivered(t)
		if p.Dropped() != 5 || len(records) != 1 || records[0].Attributes["logdrop.dropped_records"] != int64(5) {
			t.Fatalf("dropped %d, delivered %+v", p.Dropped(), records)
		}
	})
	t.Run("round overflow", func(t *testing.T) {
		transport := &holdTransport{}
		p := newHoldLogs(t, transport, &fakeClock{}, LogPipelineOptions{RequestBytes: 300})
		for i := range 4 {
			emit(p, fmt.Sprintf("r%d %s", i, strings.Repeat("x", 250)))
		}
		p.drop(2)
		emit(p, "carrier "+strings.Repeat("x", 250))
		emit(p, "last "+strings.Repeat("x", 250))
		p.Flush(5 * time.Second)
		emit(p, "next")
		p.Flush(5 * time.Second)
		records := transport.delivered(t)
		last := records[len(records)-1]
		if len(records) != 5 || p.Dropped() != 4 || last.Body != "next" || last.Attributes["logdrop.dropped_records"] != int64(4) {
			t.Fatalf("%d delivered, dropped %d, last %+v", len(records), p.Dropped(), last.Attributes)
		}
	})
}

// Through the real HTTP sender: the JSON error of a 503 decides.
func TestLog503UnavailableOverHTTP(t *testing.T) {
	for _, c := range []struct {
		body string
		kept bool
	}{{`{"error":"credential_validation_unavailable"}`, true}, {`{"error":"project_busy"}`, false}, {`not json`, false}} {
		var mu sync.Mutex
		answers := 0
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			mu.Lock()
			defer mu.Unlock()
			answers++
			if answers <= 6 {
				w.Header().Set("Content-Type", "application/json")
				w.Header().Set("Retry-After", "0")
				w.WriteHeader(503)
				_, _ = w.Write([]byte(c.body))
				return
			}
			w.WriteHeader(200)
		}))
		sender, err := NewHTTPSender(server.URL+"/v1/logs", "gzip", time.Second, "", "test")
		if err != nil {
			t.Fatal(err)
		}
		p := newHoldLogs(t, sender, &fakeClock{}, LogPipelineOptions{})
		emit(p, "a")
		if !p.Flush(5 * time.Second) {
			t.Fatal("flush")
		}
		p.Shutdown(time.Second)
		server.Close()
		// Kept: sent again until the 7th answer (200). Not kept: 5 attempts (the short 503 retry), then dropped.
		if c.kept && (p.Exported() != 1 || answers != 7 || p.Dropped() != 0) ||
			!c.kept && (p.Exported() != 0 || answers != AnswerMaxAttempts || p.Failed() != 1) {
			t.Fatalf("%s: exported %d dropped %d answers %d", c.body, p.Exported(), p.Dropped(), answers)
		}
	}
}
