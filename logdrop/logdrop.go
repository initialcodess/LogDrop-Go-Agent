// Package logdrop traces a Go service for LogDrop. Call Start once at the beginning of main and defer the function
// it returns; it reads the LOGDROP_* settings (on Kubernetes the LogDrop trace injector sets them), sets
// OpenTelemetry's global tracer provider and W3C propagators, and sends the spans of every OpenTelemetry Go
// instrumentation in the process to LogDrop, after removing everything that could carry personal or secret data.
//
//	func main() {
//		defer logdrop.Start()()
//		http.ListenAndServe(":8080", logdrop.Handler(mux))
//	}
//
// Without LOGDROP_ENDPOINT, with invalid settings or with LOGDROP_ENABLED=false the service runs untraced, with one
// line on standard error that says why; no call of this package ever fails the service.
//
// With LOGDROP_LOGS_ENABLED=true it also sends log/slog WARN and higher records, masked, through SlogHandler:
//
//	slog.SetDefault(slog.New(logdrop.SlogHandler(slog.Default().Handler())))
//
// Two settings keep the span volume down: LOGDROP_DISABLED_INSTRUMENTATIONS switches the tracing of wrapped libraries
// off, by group (redis, sql, http-client, messaging, grpc) or package name (logdropredis, otelgrpc), and
// LOGDROP_MAX_SPANS_PER_SECOND (default 100, with a burst of 60 seconds' worth; 0 is no limit) bounds the spans the
// process starts. ExportStatus counts what was dropped.
package logdrop

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/initialcodess/LogDrop-Go-Agent/internal/agent"
	"github.com/initialcodess/LogDrop-Go-Agent/internal/diag"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/propagation"
)

// Version is the LogDrop Go agent's version.
const Version = agent.Version

var (
	mu          sync.Mutex
	started     bool
	current     *agent.Agent
	diagnostics = diag.New(nil, nil)
)

// Start starts tracing once and returns Shutdown; later calls only return Shutdown. Call it at the beginning of main:
//
//	defer logdrop.Start()()
func Start() func() {
	mu.Lock()
	defer mu.Unlock()
	if started {
		return Shutdown
	}
	started = true
	defer func() {
		if recover() != nil {
			current = nil
			diagnostics.Error("LogDrop tracing is disabled: the agent could not start.")
		}
	}()
	env := agent.Environment()
	if reason := agent.DisabledReason(env); reason != "" {
		diagnostics.Info("LogDrop tracing is disabled: " + reason)
		return Shutdown
	}
	settings := agent.ParseSettings(env)
	if !settings.Valid() {
		diagnostics.Error("LogDrop tracing is disabled: " + strings.Join(settings.Problems, " "))
		return Shutdown
	}
	if own := fmt.Sprintf("%T", otel.GetTracerProvider()); own != "*global.tracerProvider" {
		diagnostics.Error("LogDrop tracing is disabled: the application sets its own OpenTelemetry tracer provider.")
		return Shutdown
	}
	a, err := agent.New(settings, diagnostics, nil)
	if err != nil {
		diagnostics.Error("LogDrop tracing is disabled: the agent could not start.")
		return Shutdown
	}
	otel.SetErrorHandler(otel.ErrorHandlerFunc(func(err error) { diagnostics.Debug("OpenTelemetry: " + err.Error()) }))
	otel.SetTextMapPropagator(propagation.NewCompositeTextMapPropagator(propagation.TraceContext{}, propagation.Baggage{}))
	otel.SetTracerProvider(a.Tracers)
	current = a
	diagnostics.Info(fmt.Sprintf("LogDrop Go agent %s is tracing service %q (environment %q) to %s.",
		Version, settings.Service, settings.Environment, settings.EndpointHost))
	if a.Logs != nil {
		logs.Store(a.Logs)
		diagnostics.Info("LogDrop log export is on: WARN and ERROR records of log/slog (through logdrop.SlogHandler) are sent masked.")
	}
	return Shutdown
}

func running() *agent.Agent {
	mu.Lock()
	defer mu.Unlock()
	return current
}

// Shutdown sends the spans that are still queued, for at most 10 seconds, and stops tracing. Spans that end later
// are not sent.
func Shutdown() {
	if a := running(); a != nil {
		ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()
		logs.Store(nil)
		var wg sync.WaitGroup
		wg.Go(func() { a.ShutdownLogs(0) })
		_ = a.Provider.Shutdown(ctx)
		wg.Wait()
	}
}

// IsAgentAttached reports whether tracing runs in this process.
func IsAgentAttached() bool { return running() != nil }

// Flush sends the spans that ended before the call, for example before a batch job exits. It returns false when it
// did not finish in time, an export failed, or tracing does not run. The timeout is more than 0 and at most 60
// seconds; another timeout returns false.
func Flush(timeout time.Duration) bool {
	if timeout <= 0 || timeout > time.Minute {
		return false
	}
	a := running()
	if a == nil {
		return false
	}
	// Log records are flushed alongside, within the same timeout; the result is the spans'.
	var wg sync.WaitGroup
	if a.Logs != nil {
		wg.Go(func() { a.Logs.Flush(timeout) })
	}
	flushed := a.Flush(timeout)
	wg.Wait()
	return flushed
}

// Status holds the export counters of ExportStatus.
type Status struct {
	// AgentAttached is false when tracing does not run; the counters are then 0.
	AgentAttached bool
	// ExportedSpans were accepted by LogDrop.
	ExportedSpans int64
	// FailedSpans could not be sent.
	FailedSpans int64
	// RejectedSpans were refused as invalid, or dropped before sending because LogDrop would refuse them.
	RejectedSpans int64
	// PendingSpans wait to be sent.
	PendingSpans int64
	// RefusedSpans were not recorded because the active span limit was reached.
	RefusedSpans int64
	// ActiveSpans are open now.
	ActiveSpans int64
	// RateLimitedSpans were not recorded because the span rate limit (LOGDROP_MAX_SPANS_PER_SECOND) was reached.
	RateLimitedSpans int64
	// PausedSpans were not recorded while tracing was paused after LogDrop answered HTTP 429 with Retry-After.
	PausedSpans int64
	// QueueDroppedSpans had ended but were dropped because the export queue was full.
	QueueDroppedSpans int64
	// Closed is true after Shutdown.
	Closed bool
	// LogsEnabled is true when log export runs (LOGDROP_LOGS_ENABLED=true); the log counters are 0 otherwise.
	LogsEnabled bool
	// ExportedLogRecords were accepted by LogDrop.
	ExportedLogRecords int64
	// DroppedLogRecords were not delivered: the 200 per second limit, a full queue, a pause after HTTP 429 or 403
	// logs-disabled, or a failed request.
	DroppedLogRecords int64
	// FailedLogRecords were in a request that failed (also counted in DroppedLogRecords).
	FailedLogRecords int64
	// PendingLogRecords wait to be sent.
	PendingLogRecords int64
}

// ExportStatus returns the export counters.
func ExportStatus() Status {
	a := running()
	if a == nil {
		return Status{}
	}
	s := a.Status()
	return Status{AgentAttached: true, ExportedSpans: s.Exported, FailedSpans: s.Failed, RejectedSpans: s.Rejected,
		PendingSpans: s.Pending, RefusedSpans: s.Refused, ActiveSpans: s.Active, Closed: s.Closed,
		RateLimitedSpans: s.RateLimited, PausedSpans: s.Paused, QueueDroppedSpans: s.QueueDropped,
		LogsEnabled: s.LogsEnabled, ExportedLogRecords: s.LogsExported, DroppedLogRecords: s.LogsDropped,
		FailedLogRecords: s.LogsFailed, PendingLogRecords: s.LogsPending}
}

// Errors of UpdateIngestCredential.
var (
	ErrNotAttached       = errors.New("logdrop: tracing does not run in this process")
	ErrInvalidCredential = errors.New("logdrop: not a valid ingest key")
	ErrClosed            = errors.New("logdrop: tracing is shut down")
)

// UpdateIngestCredential uses key for later requests, without a restart, until the key file changes again.
func UpdateIngestCredential(key string) error {
	a := running()
	if a == nil {
		return ErrNotAttached
	}
	switch a.UpdateIngestCredential(key) {
	case agent.Invalid:
		return ErrInvalidCredential
	case agent.Closed:
		return ErrClosed
	}
	return nil
}
