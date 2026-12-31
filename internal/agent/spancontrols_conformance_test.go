package agent

import (
	"encoding/json"
	"os"
	"path/filepath"
	"reflect"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/initialcodess/LogDrop-Go-Agent/internal/core"
	"github.com/initialcodess/LogDrop-Go-Agent/internal/diag"
	"github.com/initialcodess/LogDrop-Go-Agent/internal/export"
	"go.opentelemetry.io/otel/trace"
)

// The shared span volume cases in conformance/traces/span-controls.json, copied from the Java agent (the reference):
// every case runs against the code the agent uses.

type spanControlsJSON struct {
	DisabledInstrumentations struct {
		Env    string
		Groups map[string]string
		Cases  []struct {
			Name  string
			Value *string
			Valid bool
			Names []string
		}
	}
	SpanRate struct {
		Env                    string
		Default, Min, Max, Off int
		BurstSeconds           int
		Dropped                string
		Cases                  []struct {
			Name  string
			Rate  int
			Steps []struct {
				AtMillis        int64
				Spans, Admitted int
			}
		}
		SettingCases []struct {
			Value *string
			Valid bool
			Rate  int
		}
	}
	TooManyRequests struct {
		MaxRetryAfterSeconds int64
		Pause                string
		RetryAfterCases      []struct {
			Name      string
			Header    *string
			NowMillis int64
			Seconds   *int64
		}
		DecisionCases []struct {
			Name                string
			RetryAfterSeconds   *int64
			ScheduleDelayMillis *int64
			BoundMillis         int64
			Action              string
			WaitMillis          int64
			PauseSeconds        int64
		}
	}
	Counters map[string]string
}

func spanControls(t *testing.T) spanControlsJSON {
	t.Helper()
	raw, err := os.ReadFile(filepath.Join("..", "..", "conformance", "traces", "span-controls.json"))
	if err != nil {
		t.Fatal(err)
	}
	var file spanControlsJSON
	if err := json.Unmarshal(raw, &file); err != nil {
		t.Fatal(err)
	}
	return file
}

func envWith(name string, value *string) map[string]string {
	env := baseEnv()
	if value != nil {
		env[name] = *value
	}
	return env
}

func TestSpanControlsConstantsAreTheContracts(t *testing.T) {
	file := spanControls(t)
	rate := file.SpanRate
	if rate.Env != "LOGDROP_MAX_SPANS_PER_SECOND" || rate.Default != core.DefaultSpanRate || rate.Max != core.MaxSpanRate ||
		rate.Min != 0 || rate.Off != 0 || rate.BurstSeconds != core.SpanBurstSeconds {
		t.Fatalf("span rate constants: %+v", rate)
	}
	if time.Duration(file.TooManyRequests.MaxRetryAfterSeconds)*time.Second != core.MaxTraceRetryAfter {
		t.Fatalf("Retry-After cap %d s", file.TooManyRequests.MaxRetryAfterSeconds)
	}
	if file.DisabledInstrumentations.Env != DisabledInstrumentationsEnv {
		t.Fatalf("setting %s", file.DisabledInstrumentations.Env)
	}
	for _, invalid := range []int{-1, core.MaxSpanRate + 1} {
		if _, err := core.NewSpanRateLimiter(invalid, diag.Monotonic); !core.IsLimitError(err) {
			t.Errorf("a limiter was built for %d", invalid)
		}
	}
	for _, counter := range []string{"rateLimitedSpans", "pausedSpans", "queueDroppedSpans"} {
		if _, ok := file.Counters[counter]; !ok {
			t.Errorf("the contract has no counter %s", counter)
		}
	}
	// The texts the contract quotes are the texts the agent writes.
	for _, text := range []string{
		"LogDrop span rate limit reached (LOGDROP_MAX_SPANS_PER_SECOND). New spans are being dropped.",
		"LogDrop rate-limited trace export (HTTP 429). Tracing is paused for N s.",
		"LogDrop export queue is full. Spans are being dropped.",
	} {
		if !strings.Contains(rate.Dropped+file.TooManyRequests.Pause+file.Counters["queueDroppedSpans"], text) {
			t.Errorf("the contract does not quote %q", text)
		}
	}
}

func TestDisabledInstrumentationNameCases(t *testing.T) {
	for _, c := range spanControls(t).DisabledInstrumentations.Cases {
		t.Run(c.Name, func(t *testing.T) {
			value := ""
			if c.Value != nil {
				value = *c.Value
			}
			names, ok := DisabledNames(value)
			settings := ParseSettings(envWith(DisabledInstrumentationsEnv, c.Value))
			if !c.Valid {
				if ok || settings.Valid() || !strings.HasPrefix(settings.Problems[0], "LOGDROP_DISABLED_INSTRUMENTATIONS must be") {
					t.Fatalf("accepted: %v, problems %v", names, settings.Problems)
				}
				if strings.Contains(strings.Join(settings.Problems, " "), value) {
					t.Fatalf("a problem shows the value: %v", settings.Problems)
				}
				if len(settings.DisabledInstrumentations) != 0 || Resolve(settings.DisabledInstrumentations).Any() {
					t.Fatal("an invalid value switches something off")
				}
				return
			}
			if !ok || !reflect.DeepEqual(names, c.Names) || !settings.Valid() || !reflect.DeepEqual(settings.DisabledInstrumentations, c.Names) {
				t.Fatalf("names %v (%v), settings %v %v, want %v", names, ok, settings.DisabledInstrumentations, settings.Problems, c.Names)
			}
		})
	}
	// At most 64 names, counted after duplicates.
	var many []string
	for i := 0; i < MaxDisabledNames; i++ {
		many = append(many, "n"+strings.Repeat("x", i))
	}
	if names, ok := DisabledNames(strings.Join(many, ",") + "," + many[0]); !ok || len(names) != MaxDisabledNames {
		t.Fatalf("64 names: %d %v", len(names), ok)
	}
	if _, ok := DisabledNames(strings.Join(many, ",") + ",one-more"); ok {
		t.Fatal("65 names accepted")
	}
	// Java's toLowerCase(Locale.ROOT) turns İ into two characters, the second of which no name may have.
	if _, ok := DisabledNames("İstanbul"); ok {
		t.Fatal("a name with İ accepted")
	}
}

func TestEveryGroupOfTheContractIsKnown(t *testing.T) {
	var contract []string
	for group := range spanControls(t).DisabledInstrumentations.Groups {
		contract = append(contract, group)
	}
	known := append([]string(nil), Groups...)
	sort.Strings(contract)
	sort.Strings(known)
	if !reflect.DeepEqual(contract, known) {
		t.Fatalf("groups %v, the contract's %v", known, contract)
	}
	grouped := map[string][]string{}
	for _, i := range Instrumentations {
		grouped[i.Group] = append(grouped[i.Group], i.Name)
		for _, name := range []string{i.Name, i.Upstream} {
			if name == "" {
				continue
			}
			if names, ok := DisabledNames(name); !ok || len(names) != 1 || names[0] != name {
				t.Errorf("%s is not a name the setting accepts", name)
			}
			if own := Resolve([]string{name}); own.Unknown || !own.Disabled(i.Name) {
				t.Errorf("%s is not switched off by the name %s", i.Name, name)
			}
		}
	}
	for _, group := range contract {
		switches := Resolve([]string{group})
		if switches.Unknown {
			t.Errorf("group %s is not known", group)
		}
		for _, name := range grouped[group] {
			if !switches.Disabled(name) {
				t.Errorf("group %s leaves %s on", group, name)
			}
		}
		// A group this agent has nothing for is accepted and switches nothing off.
		if len(grouped[group]) == 0 && switches.Any() {
			t.Errorf("group %s switches something off", group)
		}
		delete(grouped, group)
	}
	if len(grouped) != 0 {
		t.Fatalf("integrations in groups the contract does not have: %v", grouped)
	}
	if s := Resolve([]string{"redis", "pg.pool"}); !s.Unknown || !s.Disabled("logdropredis") || s.Disabled("logdropsql") {
		t.Fatal("an unknown name next to a group")
	}
}

func TestSpanRateCases(t *testing.T) {
	for _, c := range spanControls(t).SpanRate.Cases {
		t.Run(c.Name, func(t *testing.T) {
			var now time.Duration
			limiter, err := core.NewSpanRateLimiter(c.Rate, func() time.Duration { return now })
			if err != nil {
				t.Fatal(err)
			}
			var dropped int64
			for _, step := range c.Steps {
				now = time.Duration(step.AtMillis) * time.Millisecond
				admitted := 0
				for i := 0; i < step.Spans; i++ {
					if limiter.TryAcquire() {
						admitted++
					}
				}
				dropped += int64(step.Spans - admitted)
				if admitted != step.Admitted || limiter.Dropped() != dropped {
					t.Fatalf("at %d ms: admitted %d of %d, want %d (dropped %d)", step.AtMillis, admitted, step.Spans, step.Admitted, limiter.Dropped())
				}
			}
		})
	}
}

func TestSpanRateSettingCases(t *testing.T) {
	for _, c := range spanControls(t).SpanRate.SettingCases {
		name := "unset"
		if c.Value != nil {
			name = *c.Value
		}
		t.Run(name, func(t *testing.T) {
			settings := ParseSettings(envWith("LOGDROP_MAX_SPANS_PER_SECOND", c.Value))
			if settings.Valid() != c.Valid {
				t.Fatalf("valid %v: %v", settings.Valid(), settings.Problems)
			}
			if c.Valid && settings.MaxSpansPerSecond != c.Rate {
				t.Fatalf("rate %d, want %d", settings.MaxSpansPerSecond, c.Rate)
			}
			if !c.Valid && !strings.HasPrefix(settings.Problems[0], "LOGDROP_MAX_SPANS_PER_SECOND must be") {
				t.Fatalf("problem %q", settings.Problems[0])
			}
		})
	}
}

func TestTraceRetryAfterCases(t *testing.T) {
	for _, c := range spanControls(t).TooManyRequests.RetryAfterCases {
		t.Run(c.Name, func(t *testing.T) {
			header := ""
			if c.Header != nil {
				header = *c.Header
			}
			wait, ok := export.TraceRetryAfter(header, time.UnixMilli(c.NowMillis))
			if c.Seconds == nil {
				if ok {
					t.Fatalf("%q read as %v", header, wait)
				}
				return
			}
			if !ok || wait != time.Duration(*c.Seconds)*time.Second {
				t.Fatalf("%q: %v (%v), want %d s", header, wait, ok, *c.Seconds)
			}
		})
	}
	// A date is counted in started seconds.
	now := time.Date(2015, 10, 21, 7, 28, 0, int(500*time.Millisecond), time.UTC)
	if wait, ok := export.TraceRetryAfter("Wed, 21 Oct 2015 07:28:10 GMT", now); !ok || wait != 10*time.Second {
		t.Fatalf("9.5 s ahead: %v", wait)
	}
}

// scripted answers one trace request after another from its list, then 200.
type scripted struct {
	mu      sync.Mutex
	answers []export.Attempt
	bodies  [][]byte
}

func (s *scripted) Send(body []byte, _ string) export.Attempt {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.bodies = append(s.bodies, body)
	if len(s.answers) == 0 {
		return export.Attempt{Status: 200}
	}
	answer := s.answers[0]
	s.answers = s.answers[1:]
	return answer
}

func (s *scripted) Close() {}

func (s *scripted) requests() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.bodies)
}

// The schedule's own delays with a jitter of 1: 1 s after the first answer, 1.5 s after the second, none after the fifth.
func answeredFor(t *testing.T, scheduleDelayMillis *int64) int {
	t.Helper()
	switch {
	case scheduleDelayMillis == nil:
		return export.AnswerMaxAttempts
	case *scheduleDelayMillis == 1000:
		return 1
	case *scheduleDelayMillis == 1500:
		return 2
	}
	t.Fatalf("no schedule step for %d ms", *scheduleDelayMillis)
	return 0
}

func TestTooManyRequestsDecisionCases(t *testing.T) {
	for _, c := range spanControls(t).TooManyRequests.DecisionCases {
		t.Run(c.Name, func(t *testing.T) {
			answered := answeredFor(t, c.ScheduleDelayMillis)
			var retryAfter time.Duration
			header := ""
			if c.RetryAfterSeconds != nil {
				header = strconv.FormatInt(*c.RetryAfterSeconds, 10)
				wait, ok := export.TraceRetryAfter(header, time.Now())
				if !ok {
					t.Fatalf("Retry-After %s is not usable", header)
				}
				retryAfter = wait
			}
			bound := time.Duration(c.BoundMillis) * time.Millisecond

			// The decision of the retry schedule: wait and send the same request again, or final.
			start := 1000 * time.Second
			schedule := export.NewRetrySchedule(func() time.Duration { return start }, func() float64 { return 1 }, time.Hour)
			delay, resend := schedule.AnswerDelayAfter(start, bound, start, answered, retryAfter)
			if c.Action == "resend" {
				if !resend || delay != time.Duration(c.WaitMillis)*time.Millisecond {
					t.Fatalf("delay %v (%v), want %d ms", delay, resend, c.WaitMillis)
				}
				return
			}
			if c.Action != "final" || resend {
				t.Fatalf("delay %v for a %s case", delay, c.Action)
			}

			// What the exporter does with a final 429: its spans failed, and tracing paused for Retry-After. The answers
			// before the last come without a Retry-After and almost at once (a tiny jitter), so the schedule is where the
			// case says when the last one arrives.
			var clock atomic.Int64
			clock.Store(int64(start))
			now := func() time.Duration { return time.Duration(clock.Load()) }
			transport := &scripted{}
			for i := 1; i < answered; i++ {
				transport.answers = append(transport.answers, export.Attempt{Status: 429})
			}
			transport.answers = append(transport.answers, export.Attempt{Status: 429, RetryAfter: header})
			out := &output{}
			exporter := export.NewExporter(transport, export.FixedKey("ldtk_test"),
				export.NewRetrySchedule(now, func() float64 { return 0.002 }, time.Hour), diag.New(out.write, nil), "none", bound,
				nil, nil)
			wall := time.Now().UnixNano()
			if exporter.Export([]core.SpanData{{Name: "work", Kind: trace.SpanKindInternal, TraceID: trace.TraceID{1},
				SpanID: trace.SpanID{2}, StartUnixNano: wall, EndUnixNano: wall + 1}}) {
				t.Fatal("exported")
			}
			if transport.requests() != answered || exporter.Failed() != 1 {
				t.Fatalf("%d requests, failed %d", transport.requests(), exporter.Failed())
			}
			pause := exporter.Pause()
			if c.PauseSeconds == 0 {
				if pause.Paused() || strings.Contains(out.text(), "Tracing is paused") {
					t.Fatalf("paused: %s", out.text())
				}
				return
			}
			if !pause.Paused() {
				t.Fatal("not paused")
			}
			clock.Add(int64(time.Duration(c.PauseSeconds)*time.Second) - 1)
			if !pause.Paused() {
				t.Fatalf("the pause ended before %d s", c.PauseSeconds)
			}
			clock.Add(1)
			if pause.Paused() {
				t.Fatalf("the pause lasts longer than %d s", c.PauseSeconds)
			}
			want := "[logdrop-agent] WARN LogDrop rate-limited trace export (HTTP 429). Tracing is paused for " + header + " s."
			if strings.Count(out.text(), want) != 1 {
				t.Fatalf("warning: %s", out.text())
			}
		})
	}
}

// output collects the agent's diagnostics lines.
type output struct {
	mu    sync.Mutex
	lines []string
}

func (o *output) write(line string) {
	o.mu.Lock()
	o.lines = append(o.lines, line)
	o.mu.Unlock()
}

func (o *output) text() string {
	o.mu.Lock()
	defer o.mu.Unlock()
	return strings.Join(o.lines, "\n")
}

func TestPauseDropsNewSpansCountsThemAndEndsByItself(t *testing.T) {
	now := 5 * time.Nanosecond
	pause := core.NewTracePause(func() time.Duration { return now })
	if pause.Paused() || pause.Dropping() {
		t.Fatal("paused at the start")
	}
	pause.PauseFor(0)
	if pause.Paused() {
		t.Fatal("a pause of 0")
	}
	pause.PauseFor(10 * time.Second)
	if !pause.Dropping() || !pause.Dropping() || pause.Dropped() != 2 {
		t.Fatalf("dropped %d", pause.Dropped())
	}
	// A shorter pause never shortens the running one; a longer one extends it.
	pause.PauseFor(time.Second)
	now += 9 * time.Second
	if !pause.Paused() {
		t.Fatal("shortened")
	}
	pause.PauseFor(5 * time.Second)
	now += 4 * time.Second
	if !pause.Paused() {
		t.Fatal("not extended")
	}
	now += time.Second
	if pause.Paused() || pause.Dropping() || pause.Dropped() != 2 {
		t.Fatal("the pause did not end by itself")
	}
	// Never longer than the contract's cap.
	pause.PauseFor(time.Hour)
	now += core.MaxTraceRetryAfter - 1
	if !pause.Paused() {
		t.Fatal("cut short")
	}
	now++
	if pause.Paused() {
		t.Fatal("longer than the cap")
	}
}

func TestAdmissionChecksThePauseThenTheRateThenTheActiveLimit(t *testing.T) {
	var now time.Duration
	clock := func() time.Duration { return now }
	refusals, rateWarnings := 0, 0
	pause := core.NewTracePause(clock)
	// 1 span per second: the bucket starts with 60.
	rate, _ := core.NewSpanRateLimiter(1, clock)
	admission := NewAdmission(2, 0, func() { refusals++ }, clock).Guard(pause, rate, func() { rateWarnings++ })
	admitted := func(a *Admission) bool { return a.ShouldSample(samplingParameters()).Decision == 2 }
	if !admitted(admission) || !admitted(admission) {
		t.Fatal("the first two spans")
	}
	// The active limit refuses the third; it took a token like every span that reached the rate check.
	if admitted(admission) || admission.Refused() != 1 || refusals != 1 {
		t.Fatal("the third span")
	}
	pause.PauseFor(30 * time.Second)
	if admitted(admission) || admission.Paused() != 1 || admission.RateLimited() != 0 || admission.Refused() != 1 {
		t.Fatalf("paused: %d %d %d", admission.Paused(), admission.RateLimited(), admission.Refused())
	}
	now = 30 * time.Second

	wideRate, _ := core.NewSpanRateLimiter(1, clock)
	wide := NewAdmission(1000, 0, func() { refusals++ }, clock).Guard(pause, wideRate, func() { rateWarnings++ })
	for i := 0; i < 60; i++ {
		if !admitted(wide) {
			t.Fatalf("span %d of the bucket", i)
		}
	}
	if admitted(wide) || wide.RateLimited() != 1 || rateWarnings != 1 || wide.Active() != 60 || wide.Refused() != 0 {
		t.Fatalf("over the rate: %d %d %d", wide.RateLimited(), rateWarnings, wide.Active())
	}
	// Without a limiter or a pause nothing changes.
	plain := NewAdmission(1, 0, func() {}, clock)
	if !admitted(plain) || plain.RateLimited() != 0 || plain.Paused() != 0 {
		t.Fatal("plain admission")
	}
}
