package agent

import (
	"bytes"
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/initialcodess/LogDrop-Go-Agent/internal/diag"
	"github.com/initialcodess/LogDrop-Go-Agent/internal/export"
	"github.com/initialcodess/LogDrop-Go-Agent/internal/otlptest"
	"go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp"
	"go.opentelemetry.io/otel/trace"
)

// LogDrop-Backend-Spring#1332 in the agent: the settings, the counters and the pipeline around the core's rules.

const (
	rateWarning  = "[logdrop-agent] WARN LogDrop span rate limit reached (LOGDROP_MAX_SPANS_PER_SECOND). New spans are being dropped."
	queueWarning = "[logdrop-agent] WARN LogDrop export queue is full. Spans are being dropped."
	pauseWarning = "[logdrop-agent] WARN LogDrop rate-limited trace export (HTTP 429). Tracing is paused for "
)

func controlsEnv(pairs ...string) map[string]string {
	env := baseEnv()
	for i := 0; i < len(pairs); i += 2 {
		env[pairs[i]] = pairs[i+1]
	}
	return env
}

func startAgent(t *testing.T, env map[string]string, transport export.Transport) (*Agent, *output) {
	t.Helper()
	settings := ParseSettings(env)
	if !settings.Valid() {
		t.Fatalf("settings: %v", settings.Problems)
	}
	out := &output{}
	a, err := New(settings, diag.New(out.write, nil), transport)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = a.Provider.Shutdown(context.Background()) })
	return a, out
}

func work(a *Agent, name string) trace.Span {
	_, span := a.Tracers.Tracer("test").Start(context.Background(), name)
	span.End()
	return span
}

func TestSpansOverTheRateAreDroppedCountedAndReportedOnce(t *testing.T) {
	sent := &capture{}
	// 1 span per second: the bucket starts with 60.
	a, out := startAgent(t, controlsEnv("LOGDROP_MAX_SPANS_PER_SECOND", "1"), sent)
	recorded := 0
	for i := 0; i < 75; i++ {
		if span := work(a, "work"); span.SpanContext().IsSampled() {
			recorded++
		}
	}
	if !a.Flush(5 * time.Second) {
		t.Fatal("flush")
	}
	exported := len(sent.spans(t))
	s := a.Status()
	if exported < 60 || exported > 61 || recorded != exported {
		t.Fatalf("the bucket's 60, plus at most one refilled meanwhile: exported %d, recorded %d", exported, recorded)
	}
	if s.RateLimited != int64(75-exported) || s.Exported != int64(exported) || s.Refused != 0 || s.Paused != 0 ||
		s.QueueDropped != 0 || s.Active != 0 {
		t.Fatalf("status %+v", s)
	}
	if strings.Count(out.text(), rateWarning) != 1 {
		t.Fatalf("the warning, once per diagnostics interval: %s", out.text())
	}
}

func TestZeroSwitchesTheRateLimitOff(t *testing.T) {
	sent := &capture{}
	a, out := startAgent(t, controlsEnv("LOGDROP_MAX_SPANS_PER_SECOND", "0", "LOGDROP_MAX_QUEUE_SIZE", "65536"), sent)
	for i := 0; i < 20_000; i++ {
		work(a, "work")
	}
	if !a.Flush(10 * time.Second) {
		t.Fatal("flush")
	}
	if s := a.Status(); s.RateLimited != 0 || s.Exported+s.QueueDropped != 20_000 || s.Exported != int64(len(sent.spans(t))) {
		t.Fatalf("status %+v", s)
	}
	if strings.Contains(out.text(), rateWarning) {
		t.Fatalf("warning: %s", out.text())
	}
	// The default is 100 a second with a bucket of 6,000.
	limited, _ := startAgent(t, controlsEnv("LOGDROP_MAX_QUEUE_SIZE", "65536"), &capture{})
	for i := 0; i < 6_100; i++ {
		work(limited, "work")
	}
	if s := limited.Status(); s.RateLimited < 1 || s.RateLimited > 100 {
		t.Fatalf("default rate: %+v", s)
	}
}

// held holds every request until released, like a gateway that does not answer.
type held struct {
	release chan struct{}
	mu      sync.Mutex
	spans   int
}

func (h *held) Send(body []byte, _ string) export.Attempt {
	<-h.release
	request, err := otlptest.Decode(body)
	if err != nil {
		return export.Attempt{Status: 400}
	}
	h.mu.Lock()
	h.spans += len(request.Spans)
	h.mu.Unlock()
	return export.Attempt{Status: 200}
}

func (h *held) Close() {}

func TestSpansThatDoNotFitTheExportQueueAreCountedInsteadOfLostSilently(t *testing.T) {
	gateway := &held{release: make(chan struct{})}
	a, out := startAgent(t, controlsEnv("LOGDROP_MAX_SPANS_PER_SECOND", "0", "LOGDROP_MAX_QUEUE_SIZE", "64",
		"LOGDROP_MAX_EXPORT_BATCH_SIZE", "16", "LOGDROP_SCHEDULE_DELAY", "10ms"), gateway)
	const total = 1000
	for i := 0; i < total; i++ {
		work(a, "work")
	}
	dropped := a.Status().QueueDropped
	// One batch is held by the gateway; the queue takes 64 more at most while the worker waits for it.
	if dropped < total-64-2*16 || dropped >= total {
		t.Fatalf("dropped %d", dropped)
	}
	if strings.Count(out.text(), queueWarning) != 1 {
		t.Fatalf("warning: %s", out.text())
	}
	close(gateway.release)
	if !a.Flush(10 * time.Second) {
		t.Fatal("flush")
	}
	s := a.Status()
	gateway.mu.Lock()
	received := gateway.spans
	gateway.mu.Unlock()
	if s.QueueDropped != dropped || s.Exported+s.QueueDropped != total || s.Exported != int64(received) || s.Failed != 0 {
		t.Fatalf("every span is either exported or counted as dropped: %+v (received %d)", s, received)
	}
	// The queue takes spans again.
	work(a, "later")
	if !a.Flush(10*time.Second) || a.Status().QueueDropped != dropped || a.Status().Exported != total-dropped+1 {
		t.Fatalf("after the queue drained: %+v", a.Status())
	}
}

func TestWhilePausedNoSpanIsRecordedAndQueuedBatchesFailWithoutARequest(t *testing.T) {
	sent := &capture{}
	a, _ := startAgent(t, controlsEnv("LOGDROP_SCHEDULE_DELAY", "5s"), sent)
	// Three spans are queued when LogDrop answers 429 with a Retry-After the request cannot wait for.
	for i := 0; i < 3; i++ {
		work(a, "queued")
	}
	a.exporter.Pause().PauseFor(82 * time.Second)
	_, during := a.Tracers.Tracer("test").Start(context.Background(), "during")
	if during.IsRecording() || during.SpanContext().IsSampled() {
		t.Fatal("a span that starts while paused is recorded")
	}
	during.End()
	if a.Flush(5 * time.Second) {
		t.Fatal("the flush of a failed batch succeeded")
	}
	if s := a.Status(); s.Paused != 1 || s.Failed != 3 || s.Exported != 0 || s.RateLimited != 0 || s.Active != 0 || s.Pending != 0 {
		t.Fatalf("status %+v", s)
	}
	if len(sent.spans(t)) != 0 {
		t.Fatal("a request was sent while paused")
	}
}

// gateway is a local HTTP server that answers /v1/traces from a list (then 200) and keeps what it received.
type gateway struct {
	mu       sync.Mutex
	answers  []answer
	received []received
	server   *httptest.Server
}

type answer struct {
	status     int
	retryAfter string
}

type received struct {
	at   time.Time
	body []byte
	key  string
}

func newGateway(t *testing.T, answers ...answer) *gateway {
	t.Helper()
	g := &gateway{answers: answers}
	g.server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		g.mu.Lock()
		defer g.mu.Unlock()
		if r.URL.Path != "/v1/traces" {
			w.WriteHeader(404)
			return
		}
		g.received = append(g.received, received{at: time.Now(), body: body, key: r.Header.Get("x-logdrop-ingest-key")})
		next := answer{status: 200}
		if len(g.answers) > 0 {
			next = g.answers[0]
			if len(g.answers) > 1 || g.answers[0].status == 200 {
				g.answers = g.answers[1:]
			}
		}
		if next.retryAfter != "" {
			w.Header().Set("Retry-After", next.retryAfter)
			w.Header().Set("X-LogDrop-Reason", "span_budget")
		}
		w.WriteHeader(next.status)
	}))
	t.Cleanup(g.server.Close)
	return g
}

// answer replaces what the gateway answers from now on (the last answer repeats).
func (g *gateway) answer(answers ...answer) {
	g.mu.Lock()
	g.answers = answers
	g.mu.Unlock()
}

func (g *gateway) requests() []received {
	g.mu.Lock()
	defer g.mu.Unlock()
	return append([]received(nil), g.received...)
}

func (g *gateway) env(pairs ...string) map[string]string {
	return controlsEnv(append([]string{"LOGDROP_ENDPOINT", g.server.URL, "LOGDROP_ALLOW_INSECURE_TRANSPORT", "true",
		"LOGDROP_SCHEDULE_DELAY", "20ms"}, pairs...)...)
}

// The tests below use the real HTTP sender and the real retry schedule, in real time.

func TestRetryAfterThatFitsIsWaitedForAndTheSameRequestIsSentAgain(t *testing.T) {
	t.Parallel()
	g := newGateway(t, answer{429, "2"}, answer{200, ""})
	a, out := startAgent(t, g.env(), nil)
	work(a, "work")
	if !a.Flush(10 * time.Second) {
		t.Fatalf("flush: %+v", a.Status())
	}
	requests := g.requests()
	if len(requests) != 2 || !bytes.Equal(requests[0].body, requests[1].body) || requests[1].key != "ldtk_test" {
		t.Fatalf("429, then the same request again: %d requests", len(requests))
	}
	if apart := requests[1].at.Sub(requests[0].at); apart < 1950*time.Millisecond || apart > 2600*time.Millisecond {
		t.Fatalf("Retry-After 2 s, not the schedule's 1 s: %v", apart)
	}
	if s := a.Status(); s.Exported != 1 || s.Failed != 0 || s.Paused != 0 {
		t.Fatalf("status %+v", s)
	}
	// A wait the request could make is no pause and no warning.
	if a.exporter.Pause().Paused() || strings.Contains(out.text(), "WARN") || !work(a, "after").SpanContext().IsSampled() {
		t.Fatalf("paused or warned: %s", out.text())
	}
}

func TestRetryAfterTheRequestCannotWaitForPausesTracing(t *testing.T) {
	t.Parallel()
	// The request may wait 1 s (the export timeout); LogDrop asks for 2 s.
	g := newGateway(t, answer{429, "2"})
	a, out := startAgent(t, g.env("LOGDROP_EXPORT_TIMEOUT", "1s"), nil)
	tracer := a.Tracers.Tracer("test")
	_, open := tracer.Start(context.Background(), "open when the pause starts")
	work(a, "refused")
	started := time.Now()
	if a.Flush(10 * time.Second) {
		t.Fatal("the refused batch was exported")
	}
	if time.Since(started) > 900*time.Millisecond {
		t.Fatalf("not final at once: %v", time.Since(started))
	}
	answered := g.requests()[0].at
	if s := a.Status(); len(g.requests()) != 1 || s.Failed != 1 || s.Exported != 0 || !a.exporter.Pause().Paused() {
		t.Fatalf("one request, failed, paused: %d requests, %+v", len(g.requests()), s)
	}
	if strings.Count(out.text(), pauseWarning+"2 s.") != 1 || strings.Count(out.text(), "WARN") != 1 {
		t.Fatalf("warning: %s", out.text())
	}

	// While paused: spans that start are dropped and counted, and a span that was open ends into a batch that fails
	// without a request.
	for i := 0; i < 3; i++ {
		_, span := tracer.Start(context.Background(), "during the pause")
		if span.IsRecording() || span.SpanContext().IsSampled() {
			t.Fatal("a span that starts while paused is recorded")
		}
		span.End()
	}
	open.End()
	if a.Flush(5 * time.Second) {
		t.Fatal("a batch was exported while paused")
	}
	if s := a.Status(); s.Paused != 3 || s.Failed != 2 || s.Exported != 0 || s.RateLimited != 0 || s.Refused != 0 {
		t.Fatalf("status while paused: %+v", s)
	}
	time.Sleep(time.Until(answered.Add(1500 * time.Millisecond)))
	if len(g.requests()) != 1 || !a.exporter.Pause().Paused() {
		t.Fatalf("%d requests during the pause", len(g.requests()))
	}

	// Tracing resumes by itself when the 2 s have passed.
	g.answer(answer{200, ""})
	time.Sleep(time.Until(answered.Add(2100 * time.Millisecond)))
	if !work(a, "after the pause").SpanContext().IsSampled() {
		t.Fatal("still dropping after the pause")
	}
	if !a.Flush(10 * time.Second) {
		t.Fatalf("flush after the pause: %+v", a.Status())
	}
	requests := g.requests()
	if s := a.Status(); len(requests) != 2 || s.Exported != 1 || s.Paused != 3 || s.Failed != 2 {
		t.Fatalf("after the pause: %d requests, %+v", len(requests), s)
	}
	if apart := requests[1].at.Sub(requests[0].at); apart < 2*time.Second {
		t.Fatalf("a request %v after the 429", apart)
	}
	if strings.Count(out.text(), "WARN") != 1 {
		t.Fatalf("warned again: %s", out.text())
	}
}

func TestRetryAfterBeyondTheCapPausesForTheCap(t *testing.T) {
	t.Parallel()
	g := newGateway(t, answer{429, "86400"})
	a, out := startAgent(t, g.env(), nil)
	work(a, "refused")
	if a.Flush(10*time.Second) || len(g.requests()) != 1 {
		t.Fatalf("%d requests", len(g.requests()))
	}
	if !strings.Contains(out.text(), pauseWarning+"300 s.") || !a.exporter.Pause().Paused() {
		t.Fatalf("warning: %s", out.text())
	}
}

func TestA429WithoutRetryAfterIsResentOnTheScheduleAsBefore(t *testing.T) {
	t.Parallel()
	g := newGateway(t, answer{429, ""})
	a, out := startAgent(t, g.env("LOGDROP_EXPORT_TIMEOUT", "3s"), nil)
	work(a, "work")
	if a.Flush(15 * time.Second) {
		t.Fatal("exported")
	}
	// 1 s, then 1.5 s apart (each ±20 %); the next, 2.25 s later, would start after the 3 s timeout.
	requests := g.requests()
	if len(requests) < 2 || len(requests) > 3 || !bytes.Equal(requests[0].body, requests[len(requests)-1].body) {
		t.Fatalf("%d requests", len(requests))
	}
	if apart := requests[1].at.Sub(requests[0].at); apart < 750*time.Millisecond || apart > 1500*time.Millisecond {
		t.Fatalf("the schedule's first backoff, 1 s: %v", apart)
	}
	if s := a.Status(); s.Failed != 1 || s.Paused != 0 || a.exporter.Pause().Paused() {
		t.Fatalf("no Retry-After, no pause: %+v", s)
	}
	if !strings.Contains(out.text(), "[logdrop-agent] WARN LogDrop rate-limited trace export (HTTP 429).") ||
		strings.Contains(out.text(), "Tracing is paused") || strings.Count(out.text(), "WARN") != 1 {
		t.Fatalf("warning: %s", out.text())
	}
	if !work(a, "after").SpanContext().IsSampled() {
		t.Fatal("dropping without a pause")
	}
}

func TestOnly429ReadsRetryAfter(t *testing.T) {
	t.Parallel()
	g := newGateway(t, answer{503, "4"}, answer{200, ""})
	a, out := startAgent(t, g.env(), nil)
	work(a, "work")
	if !a.Flush(10 * time.Second) {
		t.Fatalf("flush: %+v", a.Status())
	}
	requests := g.requests()
	if len(requests) != 2 {
		t.Fatalf("%d requests", len(requests))
	}
	if apart := requests[1].at.Sub(requests[0].at); apart < 750*time.Millisecond || apart > 1500*time.Millisecond {
		t.Fatalf("the schedule's 1 s, not the 503's Retry-After: %v", apart)
	}
	if a.exporter.Pause().Paused() || strings.Contains(out.text(), "WARN") {
		t.Fatalf("paused or warned: %s", out.text())
	}
}

func TestSwitchedOffInstrumentationsStartNoSpans(t *testing.T) {
	sent := &capture{}
	a, out := startAgent(t, controlsEnv(DisabledInstrumentationsEnv, " Redis, sql,http-client ,messaging,grpc,mongodb,spring-scheduling"), sent)
	if strings.Count(out.text(), "[logdrop-agent] WARN LOGDROP_DISABLED_INSTRUMENTATIONS has a name this agent does not know. That name is ignored.") != 1 ||
		strings.Contains(out.text(), "spring-scheduling") {
		t.Fatalf("one warning that names the setting, never the value: %s", out.text())
	}
	if httpScope != otelhttp.ScopeName {
		t.Fatalf("the scope of logdrop.Transport's spans is %s", otelhttp.ScopeName)
	}
	asked, ok := a.Tracers.(interface{ LogDropInstrumentationDisabled(string) bool })
	if !ok {
		t.Fatal("the wrappers cannot ask the tracer provider")
	}
	for _, i := range Instrumentations {
		if !asked.LogDropInstrumentationDisabled(i.Name) {
			t.Errorf("%s is on", i.Name)
		}
	}
	if asked.LogDropInstrumentationDisabled("spring-scheduling") || asked.LogDropInstrumentationDisabled("test") {
		t.Error("an unknown name is switched off")
	}

	parentCtx, parent := a.Tracers.Tracer("test").Start(context.Background(), "request", trace.WithSpanKind(trace.SpanKindServer))
	for _, i := range Instrumentations {
		ctx, span := a.Tracers.Tracer(i.Scope, trace.WithInstrumentationVersion("1")).Start(parentCtx, "call", trace.WithSpanKind(trace.SpanKindClient))
		if span.IsRecording() {
			t.Errorf("%s records a span", i.Name)
		}
		// What the library starts below stays a child of the request.
		if trace.SpanContextFromContext(ctx).SpanID() != parent.SpanContext().SpanID() {
			t.Errorf("%s changes the span in the context", i.Name)
		}
		span.End()
	}
	// Incoming requests through the same package as outgoing ones stay traced, and so does everything else.
	_, incoming := a.Tracers.Tracer(httpScope).Start(parentCtx, "GET /orders/{id}", trace.WithSpanKind(trace.SpanKindServer))
	incoming.End()
	_, other := a.Tracers.Tracer("github.com/example/other").Start(parentCtx, "other")
	other.End()
	parent.End()
	if !a.Flush(5 * time.Second) {
		t.Fatal("flush")
	}
	var names []string
	for _, span := range sent.spans(t) {
		names = append(names, span.Name)
	}
	if len(names) != 3 || !strings.Contains(strings.Join(names, ","), "GET /orders/{id}") || strings.Contains(strings.Join(names, ","), "call") {
		t.Fatalf("exported %v", names)
	}
	if s := a.Status(); s.Exported != 3 || s.RateLimited != 0 || s.Refused != 0 || s.Active != 0 {
		t.Fatalf("status %+v", s)
	}

	// Without the setting the process uses the SDK's tracer provider itself and nothing is switched off.
	plain, out := startAgent(t, baseEnv(), &capture{})
	if plain.Tracers != trace.TracerProvider(plain.Provider) || strings.Contains(out.text(), "WARN") {
		t.Fatal("a tracer provider of its own without the setting")
	}
	// A group this agent has nothing for switches nothing off, without a warning.
	quiet, out := startAgent(t, controlsEnv(DisabledInstrumentationsEnv, "scheduling,graphql,mongodb"), &capture{})
	if quiet.Tracers != trace.TracerProvider(quiet.Provider) || strings.Contains(out.text(), "WARN") {
		t.Fatalf("groups without integrations: %s", out.text())
	}
}
