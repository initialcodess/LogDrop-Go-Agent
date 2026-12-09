package export

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/initialcodess/LogDrop-Go-Agent/internal/core"
	"github.com/initialcodess/LogDrop-Go-Agent/internal/diag"
	"github.com/initialcodess/LogDrop-Go-Agent/internal/otlptest"
)

// logTransport answers with the queued attempts, then 200.
type logTransport struct {
	mu      sync.Mutex
	answers []Attempt
	bodies  [][]byte
	keys    []string
}

func (f *logTransport) Send(body []byte, key string) Attempt {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.bodies = append(f.bodies, body)
	f.keys = append(f.keys, key)
	if len(f.answers) == 0 {
		return Attempt{Status: 200}
	}
	a := f.answers[0]
	f.answers = f.answers[1:]
	return a
}

func (f *logTransport) Close() {}

func (f *logTransport) records(t *testing.T) []otlptest.LogRecord {
	t.Helper()
	f.mu.Lock()
	defer f.mu.Unlock()
	var out []otlptest.LogRecord
	for _, b := range f.bodies {
		request, err := otlptest.DecodeLogs(b)
		if err != nil {
			t.Fatal(err)
		}
		out = append(out, request.Records...)
	}
	return out
}

func (f *logTransport) requests() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.bodies)
}

type fakeClock struct{ now atomic.Int64 }

func (c *fakeClock) clock() time.Duration    { return time.Duration(c.now.Load()) }
func (c *fakeClock) advance(d time.Duration) { c.now.Add(int64(d)) }

func newTestLogs(t *testing.T, transport Transport, clock *fakeClock, out *lines) *LogPipeline {
	t.Helper()
	write := func(string) {}
	if out != nil {
		write = out.write
	}
	p := NewLogPipeline(transport, FixedKey("ldtk_logs"), diag.New(write, nil), "gzip", time.Second, time.Hour,
		[]core.SafeAttribute{{Key: "service.name", Value: "orders"}, {Key: "service.version", Value: "1.4.2"}},
		LogPipelineOptions{Clock: clock.clock, Retry: NewRetrySchedule(nil, func() float64 { return 0.002 }, 0)})
	t.Cleanup(func() { p.Shutdown(time.Second) })
	return p
}

func warn(body string) *core.RawLogRecord {
	return &core.RawLogRecord{TimeUnixNano: 1, SeverityNumber: 13, SeverityText: "WARN", Body: body, Scope: "orders"}
}

func emit(p *LogPipeline, body string) bool {
	if !p.Admit() {
		return false
	}
	p.Add(warn(body))
	return true
}

func TestLogExportEncodesMaskedRecords(t *testing.T) {
	transport := &logTransport{}
	p := newTestLogs(t, transport, &fakeClock{}, nil)
	raw := warn("login failed password=hunter2 for ali@x.io")
	raw.HasSpan, raw.TraceID, raw.SpanID, raw.TraceFlags = true, [16]byte{1, 2}, [8]byte{3}, 1
	raw.HasException, raw.ExceptionType, raw.ExceptionMessage = true, "*errors.errorString", "token=abc"
	raw.Attributes = []core.RawLogAttribute{{Key: "user", Value: "ali@x.io"}, {Key: "count", Value: int64(3)}}
	if !p.Admit() {
		t.Fatal("not admitted")
	}
	p.Add(raw)
	if !p.Flush(5 * time.Second) {
		t.Fatal("flush")
	}
	request, err := otlptest.DecodeLogs(transport.bodies[0])
	if err != nil {
		t.Fatal(err)
	}
	if request.Resource["service.name"] != "orders" || request.Resource["service.version"] != "1.4.2" || transport.keys[0] != "ldtk_logs" {
		t.Fatalf("resource %v", request.Resource)
	}
	r := request.Records[0]
	if r.Body != "login failed password=<secret> for <email>" || r.SeverityNumber != 13 || r.SeverityText != "WARN" ||
		r.Scope != "orders" || r.TraceID != "01020000000000000000000000000000" || r.SpanID != "0300000000000000" || r.Flags != 1 ||
		r.Time != 1 || r.Observed == 0 {
		t.Fatalf("record %+v", r)
	}
	if r.Attributes["exception.type"] != "*errors.errorString" || r.Attributes["exception.message"] != "token=<secret>" ||
		r.Attributes["user"] != "<email>" || r.Attributes["count"] != int64(3) || r.Attributes["exception.stacktrace"] != nil {
		t.Fatalf("attributes %v", r.Attributes)
	}
	if p.Exported() != 1 || p.Dropped() != 0 {
		t.Fatalf("exported %d dropped %d", p.Exported(), p.Dropped())
	}
}

func TestLogRateLimitCarriesDroppedCount(t *testing.T) {
	transport := &logTransport{}
	clock := &fakeClock{}
	p := newTestLogs(t, transport, clock, nil)
	kept := 0
	for range 250 {
		if emit(p, "slow query") {
			kept++
		}
	}
	if kept != 200 || p.Dropped() != 50 {
		t.Fatalf("kept %d dropped %d", kept, p.Dropped())
	}
	clock.advance(time.Second)
	if !emit(p, "next window") || !emit(p, "after") {
		t.Fatal("a new window admits again")
	}
	if !p.Flush(5 * time.Second) {
		t.Fatal("flush")
	}
	records := transport.records(t)
	if len(records) != 202 {
		t.Fatalf("%d records", len(records))
	}
	if _, ok := records[0].Attributes["logdrop.dropped_records"]; ok {
		t.Fatal("no drops before the first record")
	}
	if records[200].Body != "next window" || records[200].Attributes["logdrop.dropped_records"] != int64(50) {
		t.Fatalf("dropped attribute %v", records[200].Attributes)
	}
	if _, ok := records[201].Attributes["logdrop.dropped_records"]; ok {
		t.Fatal("the count is carried once")
	}
}

func TestLogQueueOverflowIsDropped(t *testing.T) {
	transport := &logTransport{}
	clock := &fakeClock{}
	p := NewLogPipeline(transport, FixedKey("ldtk_logs"), diag.New(func(string) {}, nil), "gzip", time.Second, time.Hour,
		nil, LogPipelineOptions{Clock: clock.clock, QueueSize: 5, BatchSize: 100})
	defer p.Shutdown(time.Second)
	for range 8 {
		emit(p, "x")
	}
	if p.Dropped() != 3 || p.Pending() != 5 {
		t.Fatalf("dropped %d pending %d", p.Dropped(), p.Pending())
	}
}

func TestLog429PausesForRetryAfter(t *testing.T) {
	transport := &logTransport{answers: []Attempt{{Status: 429, RetryAfter: "5"}}}
	clock := &fakeClock{}
	out := &lines{}
	p := newTestLogs(t, transport, clock, out)
	emit(p, "first")
	p.Flush(5 * time.Second)
	if transport.requests() != 1 || p.Exported() != 0 || p.Dropped() != 1 || !p.Paused() {
		t.Fatalf("requests %d exported %d dropped %d paused %v", transport.requests(), p.Exported(), p.Dropped(), p.Paused())
	}
	if emit(p, "during pause") {
		t.Fatal("admitted during the pause")
	}
	p.Flush(5 * time.Second)
	if transport.requests() != 1 || p.Dropped() != 2 {
		t.Fatalf("sent during the pause: %d", transport.requests())
	}
	clock.advance(5 * time.Second)
	if p.Paused() || !emit(p, "after pause") {
		t.Fatal("still paused after Retry-After")
	}
	p.Flush(5 * time.Second)
	records := transport.records(t)
	last := records[len(records)-1]
	if transport.requests() != 2 || last.Body != "after pause" || last.Attributes["logdrop.dropped_records"] != int64(2) {
		t.Fatalf("after the pause: %d requests, %+v", transport.requests(), last)
	}
	if !strings.Contains(out.joined(), "HTTP 429") {
		t.Fatal("no warning")
	}
}

func TestLog403LogsDisabledPausesTenMinutes(t *testing.T) {
	transport := &logTransport{answers: []Attempt{{Status: 403, Reason: "logs-disabled"}}}
	clock := &fakeClock{}
	p := newTestLogs(t, transport, clock, nil)
	emit(p, "first")
	p.Flush(5 * time.Second)
	if !p.Paused() || p.Dropped() != 1 || p.Failed() != 0 {
		t.Fatalf("paused %v dropped %d failed %d", p.Paused(), p.Dropped(), p.Failed())
	}
	clock.advance(LogsDisabledPause - time.Second)
	if emit(p, "still paused") {
		t.Fatal("admitted during the pause")
	}
	clock.advance(time.Second)
	if !emit(p, "resumed") {
		t.Fatal("still paused after 10 minutes")
	}
	p.Flush(5 * time.Second)
	if transport.requests() != 2 || p.Exported() != 1 {
		t.Fatalf("requests %d exported %d", transport.requests(), p.Exported())
	}
}

func TestLog403WithoutReasonIsNotAPause(t *testing.T) {
	transport := &logTransport{answers: []Attempt{{Status: 403}, {Status: 401}}}
	p := newTestLogs(t, transport, &fakeClock{}, nil)
	emit(p, "a")
	p.Flush(5 * time.Second)
	emit(p, "b")
	p.Flush(5 * time.Second)
	if p.Paused() || p.Failed() != 2 || p.Dropped() != 0 || transport.requests() != 2 {
		t.Fatalf("paused %v failed %d dropped %d", p.Paused(), p.Failed(), p.Dropped())
	}
}

func TestLogRetriesLikeTraces(t *testing.T) {
	transport := &logTransport{answers: []Attempt{{Status: 503}, {NoResponse: true, Code: "ECONNRESET"}}}
	p := newTestLogs(t, transport, &fakeClock{}, nil)
	emit(p, "a")
	if !p.Flush(10 * time.Second) {
		t.Fatal("flush")
	}
	if transport.requests() != 3 || p.Exported() != 1 {
		t.Fatalf("requests %d exported %d", transport.requests(), p.Exported())
	}
}

func TestRetryAfter(t *testing.T) {
	now := time.Date(2026, 12, 9, 10, 0, 0, 0, time.UTC)
	cases := map[string]time.Duration{
		"":                              DefaultRetryAfter,
		"bogus":                         DefaultRetryAfter,
		"-5":                            DefaultRetryAfter,
		"0":                             0,
		" 30 ":                          30 * time.Second,
		"7200":                          MaxRetryAfter,
		"99999999999999999999999":       MaxRetryAfter,
		"Wed, 09 Dec 2026 10:02:00 GMT": 2 * time.Minute,
		"Wed, 09 Dec 2026 09:00:00 GMT": 0,
		"Wed, 09 Dec 2026 20:00:00 GMT": MaxRetryAfter,
	}
	for value, want := range cases {
		if got := RetryAfter(value, now); got != want {
			t.Errorf("Retry-After %q: %v, want %v", value, got, want)
		}
	}
}

// Through the real HTTP sender: the path, headers and Retry-After of a real answer.
func TestLogExportOverHTTP(t *testing.T) {
	var mu sync.Mutex
	var paths, keys, encodings []string
	answer := 429
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		paths = append(paths, r.URL.Path)
		keys = append(keys, r.Header.Get(core.IngestKeyHeader))
		encodings = append(encodings, r.Header.Get("Content-Encoding"))
		if answer == 429 {
			w.Header().Set("Retry-After", "120")
		}
		w.WriteHeader(answer)
		answer = 200
	}))
	defer server.Close()
	sender, err := NewHTTPSender(server.URL+"/v1/logs", "gzip", time.Second, "", "test")
	if err != nil {
		t.Fatal(err)
	}
	clock := &fakeClock{}
	p := newTestLogs(t, sender, clock, nil)
	emit(p, "a")
	p.Flush(5 * time.Second)
	if !p.Paused() {
		t.Fatal("not paused")
	}
	clock.advance(119 * time.Second)
	if p.Admit() {
		t.Fatal("pause shorter than Retry-After")
	}
	clock.advance(time.Second)
	emit(p, "b")
	p.Flush(5 * time.Second)
	mu.Lock()
	defer mu.Unlock()
	if len(paths) != 2 || paths[0] != "/v1/logs" || keys[0] != "ldtk_logs" || encodings[0] != "gzip" || p.Exported() != 1 {
		t.Fatalf("paths %v keys %v exported %d", paths, keys, p.Exported())
	}
}
