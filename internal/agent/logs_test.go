package agent

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/initialcodess/LogDrop-Go-Agent/internal/core"
	"github.com/initialcodess/LogDrop-Go-Agent/internal/diag"
	"github.com/initialcodess/LogDrop-Go-Agent/internal/export"
)

func TestLogsSwitch(t *testing.T) {
	for value, on := range map[string]bool{"true": true, " TRUE ": true, "True": true, "": false, "false": false,
		"1": false, "yes": false, "on": false, "true1": false} {
		env := baseEnv()
		if value != "" {
			env["LOGDROP_LOGS_ENABLED"] = value
		}
		if got := ParseSettings(env).LogsEnabled; got != on {
			t.Errorf("LOGDROP_LOGS_ENABLED=%q: %v", value, got)
		}
	}
	if s := ParseSettings(baseEnv()); s.LogsEndpoint != "https://otel.example.com/v1/logs" {
		t.Fatalf("logs endpoint %s", s.LogsEndpoint)
	}
	env := baseEnv()
	env["LOGDROP_ENDPOINT"] = "https://otel.example.com:8443/v1/traces"
	if s := ParseSettings(env); s.LogsEndpoint != "https://otel.example.com:8443/v1/logs" {
		t.Fatalf("logs endpoint %s", s.LogsEndpoint)
	}
}

// countingTransport counts requests and answers with status.
type countingTransport struct {
	mu       sync.Mutex
	requests int
	status   int
	reason   string
}

func (c *countingTransport) Send([]byte, string) export.Attempt {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.requests++
	return export.Attempt{Status: c.status, Reason: c.reason, RetryAfter: "30"}
}

func (c *countingTransport) Close() {}

func (c *countingTransport) count() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.requests
}

func TestLogsOffByDefault(t *testing.T) {
	for _, value := range []string{"", "false", "yes"} {
		env := baseEnv()
		if value != "" {
			env["LOGDROP_LOGS_ENABLED"] = value
		}
		logs := &countingTransport{status: 200}
		a, err := NewWithLogs(ParseSettings(env), diag.New(func(string) {}, nil), &capture{}, logs)
		if err != nil {
			t.Fatal(err)
		}
		if a.Logs != nil || a.Status().LogsEnabled {
			t.Fatalf("LOGDROP_LOGS_ENABLED=%q built a log pipeline", value)
		}
		a.ShutdownLogs(time.Second)
		_ = a.Provider.Shutdown(context.Background())
		if logs.count() != 0 {
			t.Fatal("a log request was sent")
		}
	}
}

// A 429 or 403 logs-disabled on /v1/logs pauses log export only; traces keep going.
func TestLogPauseLeavesTracesAlone(t *testing.T) {
	for _, logAnswer := range []*countingTransport{{status: 429}, {status: 403, reason: "logs-disabled"}} {
		env := baseEnv()
		env["LOGDROP_LOGS_ENABLED"] = "true"
		env["LOGDROP_SCHEDULE_DELAY"] = "20ms"
		traces := &capture{}
		a, err := NewWithLogs(ParseSettings(env), diag.New(func(string) {}, nil), traces, logAnswer)
		if err != nil {
			t.Fatal(err)
		}
		if a.Logs == nil || !a.Status().LogsEnabled {
			t.Fatal("no log pipeline")
		}
		if a.Logs.Admit() {
			a.Logs.Add(&core.RawLogRecord{SeverityNumber: 17, Body: "boom"})
		}
		a.Logs.Flush(5 * time.Second)
		if !a.Logs.Paused() || logAnswer.count() != 1 {
			t.Fatalf("status %d: not paused", logAnswer.status)
		}
		_, span := a.Provider.Tracer("test").Start(context.Background(), "work")
		span.End()
		if !a.Flush(5*time.Second) || len(traces.spans(t)) != 1 {
			t.Fatalf("status %d: traces stopped", logAnswer.status)
		}
		if s := a.Status(); s.LogsDropped != 1 || s.Exported != 1 {
			t.Fatalf("status %+v", s)
		}
		a.ShutdownLogs(time.Second)
		_ = a.Provider.Shutdown(context.Background())
	}
}
