package logdrop

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"log"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/initialcodess/LogDrop-Go-Agent/internal/diag"
	"github.com/initialcodess/LogDrop-Go-Agent/internal/export"
	"github.com/initialcodess/LogDrop-Go-Agent/internal/otlptest"
	"go.opentelemetry.io/otel/trace"
)

type logSink struct {
	mu     sync.Mutex
	bodies [][]byte
}

func (s *logSink) Send(body []byte, _ string) export.Attempt {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.bodies = append(s.bodies, body)
	return export.Attempt{Status: 200}
}

func (s *logSink) Close() {}

func (s *logSink) records(t *testing.T) []otlptest.LogRecord {
	t.Helper()
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []otlptest.LogRecord
	for _, b := range s.bodies {
		r, err := otlptest.DecodeLogs(b)
		if err != nil {
			t.Fatal(err)
		}
		out = append(out, r.Records...)
	}
	return out
}

// withLogs installs a log pipeline the way Start does with LOGDROP_LOGS_ENABLED=true.
func withLogs(t *testing.T) (*export.LogPipeline, *logSink) {
	t.Helper()
	t.Setenv("LOGDROP_LOGS_ENABLED", "true")
	sink := &logSink{}
	p := export.NewLogPipeline(sink, export.FixedKey("ldtk_logs"), diag.New(func(string) {}, nil), "gzip", time.Second,
		time.Hour, nil, export.LogPipelineOptions{})
	logs.Store(p)
	t.Cleanup(func() {
		logs.Store(nil)
		p.Shutdown(time.Second)
	})
	return p, sink
}

func TestSlogHandlerIsNextWhenLogsAreOff(t *testing.T) {
	t.Setenv("LOGDROP_LOGS_ENABLED", "")
	next := slog.NewTextHandler(io.Discard, nil)
	if SlogHandler(next) != slog.Handler(next) || NewSlogHandler() != slog.DiscardHandler {
		t.Fatal("log export is off: the handler must be next itself")
	}
	t.Setenv("LOGDROP_LOGS_ENABLED", "yes")
	if SlogHandler(next) != slog.Handler(next) {
		t.Fatal("only true turns log export on")
	}
}

type stackErr struct{ msg string }

func (e *stackErr) Error() string { return e.msg }

func (e *stackErr) Format(s fmt.State, verb rune) {
	if s.Flag('+') {
		_, _ = io.WriteString(s, e.msg+"\nmain.pay\n\t/app/pay.go:42 user=ali@x.io")
		return
	}
	_, _ = io.WriteString(s, e.msg)
}

func TestSlogHandlerSendsWarnAndAbove(t *testing.T) {
	p, sink := withLogs(t)
	var local bytes.Buffer
	logger := slog.New(SlogHandler(slog.NewTextHandler(&local, nil)))

	sc := trace.NewSpanContext(trace.SpanContextConfig{TraceID: trace.TraceID{0xab}, SpanID: trace.SpanID{0xcd},
		TraceFlags: trace.FlagsSampled})
	ctx := trace.ContextWithSpanContext(context.Background(), sc)

	logger.Info("info is local only", "user", "ali@x.io")
	requestLogger := logger.With(LoggerKey, "payments", "tenant", "acme").WithGroup("req").With("id", 7)
	requestLogger.WarnContext(ctx, "login failed password=hunter2 for ali@x.io", slog.Group("http", "method", "GET"),
		"db.password", "s3cret", "elapsed", 1500*time.Millisecond)
	logger.ErrorContext(ctx, "open failed", "err", &fs.PathError{Op: "open", Path: "/etc/x", Err: fs.ErrNotExist}, "attempt", uint64(2))
	logger.Log(ctx, slog.LevelError+4, "fatal", "error", &stackErr{"pay token=abc failed"})
	logger.Error("plain", "cause", errors.New("first error value"), "other", errors.New("second"))
	if !p.Flush(5 * time.Second) {
		t.Fatal("flush")
	}
	records := sink.records(t)
	if len(records) != 4 {
		t.Fatalf("%d records: %+v", len(records), records)
	}
	warn, failed, fatal, plain := records[0], records[1], records[2], records[3]
	if warn.SeverityNumber != 13 || warn.SeverityText != "WARN" || warn.Body != "login failed password=<secret> for <email>" ||
		warn.Scope != "payments" || warn.TraceID != "ab000000000000000000000000000000" || warn.SpanID != "cd00000000000000" ||
		warn.Flags != 1 || warn.Time == 0 {
		t.Fatalf("warn %+v", warn)
	}
	if warn.Attributes["tenant"] != "acme" || warn.Attributes["req.id"] != int64(7) || warn.Attributes["req.http.method"] != "GET" ||
		warn.Attributes["req.db.password"] != "<secret>" || warn.Attributes["req.elapsed"] != "1.5s" || warn.Attributes[LoggerKey] != nil ||
		len(warn.Attributes) != 5 {
		t.Fatalf("warn attributes %v", warn.Attributes)
	}
	if failed.SeverityNumber != 17 || failed.SeverityText != "ERROR" || failed.Scope != "log/slog" ||
		failed.Attributes["exception.type"] != "*fs.PathError" || failed.Attributes["exception.message"] != "open /etc/x: file does not exist" ||
		failed.Attributes["exception.stacktrace"] != nil || failed.Attributes["err"] != nil || failed.Attributes["attempt"] != int64(2) {
		t.Fatalf("error %+v", failed)
	}
	if fatal.SeverityNumber != 21 || fatal.SeverityText != "FATAL" || fatal.Attributes["exception.type"] != "*logdrop.stackErr" ||
		fatal.Attributes["exception.message"] != "pay token=<secret> failed" ||
		fatal.Attributes["exception.stacktrace"] != "pay token=<secret> failed\nmain.pay\n\t/app/pay.go:42 user=<email>" {
		t.Fatalf("fatal %+v", fatal)
	}
	if plain.TraceID != "" || plain.Attributes["exception.message"] != "first error value" || plain.Attributes["other"] != "second" {
		t.Fatalf("plain %+v", plain)
	}
	// Local logging got every record, unmasked, as before.
	for _, want := range []string{"info is local only", "user=ali@x.io", "password=hunter2", "level=ERROR+4"} {
		if !strings.Contains(local.String(), want) {
			t.Fatalf("local output lacks %q:\n%s", want, local.String())
		}
	}
}

func TestSlogHandlerEnabledAndNextLevel(t *testing.T) {
	_, sink := withLogs(t)
	var local bytes.Buffer
	handler := SlogHandler(slog.NewTextHandler(&local, &slog.HandlerOptions{Level: slog.LevelError}))
	ctx := context.Background()
	if !handler.Enabled(ctx, slog.LevelWarn) || handler.Enabled(ctx, slog.LevelInfo) || handler.Enabled(ctx, slog.LevelDebug) {
		t.Fatal("Enabled: WARN and up for LogDrop, the next handler's own level otherwise")
	}
	logger := slog.New(handler)
	logger.Warn("to LogDrop only")
	logger.Info("nowhere")
	logs.Load().Flush(5 * time.Second)
	if strings.Contains(local.String(), "to LogDrop only") || len(sink.records(t)) != 1 {
		t.Fatalf("local %q, %d records", local.String(), len(sink.records(t)))
	}
	logs.Store(nil)
	if handler.Enabled(ctx, slog.LevelWarn) {
		t.Fatal("no pipeline: only the next handler decides")
	}
}

// The documented one line, over slog's own default handler: no deadlock, the same local lines as before.
func TestSlogDefaultHandlerOneLine(t *testing.T) {
	_, sink := withLogs(t)
	var local bytes.Buffer
	previous, writer, flags := slog.Default(), log.Writer(), log.Flags()
	log.SetOutput(&local)
	log.SetFlags(0)
	t.Cleanup(func() {
		slog.SetDefault(previous)
		log.SetOutput(writer)
		log.SetFlags(flags)
	})

	slog.SetDefault(slog.New(SlogHandler(slog.Default().Handler())))
	done := make(chan struct{})
	go func() {
		defer close(done)
		slog.Warn("disk almost full", "free", 3, slog.Group("disk", "name", "sda"))
		slog.With("tenant", "acme").WithGroup("req").Error("failed", "id", 7)
		slog.Info("started")
		log.Print("plain log line")
	}()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("deadlock")
	}
	want := "WARN disk almost full free=3 disk.name=sda\nERROR failed tenant=acme req.id=7\nINFO started\nINFO plain log line\n"
	if local.String() != want {
		t.Fatalf("local output %q, want %q", local.String(), want)
	}
	logs.Load().Flush(5 * time.Second)
	if records := sink.records(t); len(records) != 2 || records[1].Attributes["req.id"] != int64(7) {
		t.Fatalf("records %+v", records)
	}
}
