package agent

import (
	"fmt"
	"time"

	"github.com/initialcodess/LogDrop-Go-Agent/internal/core"
	"github.com/initialcodess/LogDrop-Go-Agent/internal/diag"
	"github.com/initialcodess/LogDrop-Go-Agent/internal/export"
	"go.opentelemetry.io/otel/sdk/resource"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/trace"
)

// AbandonedSpan is how long an open span counts against the active span limit.
const AbandonedSpan = 15 * time.Minute

// Agent is a running LogDrop pipeline.
type Agent struct {
	Settings  *Settings
	Provider  *sdktrace.TracerProvider
	admission *Admission
	queue     *export.Queue
	exporter  *export.Exporter
	keys      *export.KeySource
	// Logs is nil unless LOGDROP_LOGS_ENABLED=true.
	Logs *export.LogPipeline
	// Tracers is the tracer provider the process uses: Provider, or with LOGDROP_DISABLED_INSTRUMENTATIONS Provider
	// behind the switches (the switched-off integrations get tracers that start no spans).
	Tracers  trace.TracerProvider
	switches *Switches
}

// Status holds the export counters.
type Status struct {
	Exported, Failed, Rejected, Pending, Refused, Active, Abandoned int64
	Closed                                                          bool
	LogsEnabled                                                     bool
	LogsExported, LogsDropped, LogsFailed, LogsPending              int64

	// RateLimited, Paused and QueueDropped count the spans dropped by LOGDROP_MAX_SPANS_PER_SECOND, while tracing was
	// paused after a 429, and because the export queue was full.
	RateLimited, Paused, QueueDropped int64
}

// New builds the pipeline from settings, or returns the reason it stays off. transport replaces the HTTP sender in
// tests.
func New(settings *Settings, diagnostics *diag.Diagnostics, transport export.Transport) (*Agent, error) {
	return NewWithLogs(settings, diagnostics, transport, nil)
}

// NewWithLogs is New with logTransport replacing the log export's HTTP sender in tests.
func NewWithLogs(settings *Settings, diagnostics *diag.Diagnostics, transport, logTransport export.Transport) (*Agent, error) {
	diagnostics.SetDebug(settings.Debug)
	var keys *export.KeySource
	if settings.KeyFile != "" {
		keys = export.FileKey(settings.KeyFile, diagnostics, nil)
	} else {
		keys = export.FixedKey(settings.InlineKey)
	}
	timeout := time.Duration(settings.ExportTimeoutMillis) * time.Millisecond
	if transport == nil {
		sender, err := export.NewHTTPSender(settings.TracesEndpoint, settings.Compression, timeout, settings.CAFile,
			Distribution+"/"+Version)
		if err != nil {
			return nil, fmt.Errorf("transport: %w", err)
		}
		transport = sender
	}
	resourceAttributes := BuildResource(settings, Detect())
	exporter := export.NewExporter(transport, keys, export.NewRetrySchedule(nil, nil, 0), diagnostics,
		settings.Compression, timeout, resourceAttributes, nil)
	queue := export.NewQueue(exporter, settings.MaxQueueSize, settings.MaxExportBatchSize,
		time.Duration(settings.ScheduleDelayMillis)*time.Millisecond)
	rate, err := core.NewSpanRateLimiter(settings.MaxSpansPerSecond, diag.Monotonic)
	if err != nil {
		return nil, fmt.Errorf("span rate: %w", err)
	}
	admission := NewAdmission(settings.Limits.MaxActiveSpans, AbandonedSpan, func() {
		diagnostics.Warn("admission", "LogDrop active span limit reached. New spans are being refused.")
	}, nil).Guard(exporter.Pause(), rate, func() {
		diagnostics.Warn("span-rate", "LogDrop span rate limit reached (LOGDROP_MAX_SPANS_PER_SECOND). New spans are being dropped.")
	})
	provider := sdktrace.NewTracerProvider(
		sdktrace.WithSampler(admission),
		sdktrace.WithSpanProcessor(NewProcessor(admission, settings.Limits, queue)),
		// LogDrop's identity is the exporter's own resource; the SDK's detectors and OTEL_RESOURCE_ATTRIBUTES are left out.
		sdktrace.WithResource(resource.Empty()),
	)
	a := &Agent{Settings: settings, Provider: provider, Tracers: provider, switches: Resolve(settings.DisabledInstrumentations),
		admission: admission, queue: queue, exporter: exporter, keys: keys}
	if a.switches.Any() {
		a.Tracers = &tracers{sdk: provider, switches: a.switches}
	}
	if a.switches.Unknown {
		diagnostics.Warn("disabled-instrumentations", "LOGDROP_DISABLED_INSTRUMENTATIONS has a name this agent does not know. That name is ignored.")
	}
	if settings.LogsEnabled {
		// Same host, ingest key and resource as traces (service.version is LOGDROP_RELEASE; the agent reads no other
		// resource attributes); its own connection pool and retry schedule.
		if logTransport == nil {
			sender, err := export.NewHTTPSender(settings.LogsEndpoint, settings.Compression, timeout, settings.CAFile,
				Distribution+"/"+Version)
			if err != nil {
				return nil, fmt.Errorf("transport: %w", err)
			}
			logTransport = sender
		}
		a.Logs = export.NewLogPipeline(logTransport, keys, diagnostics, settings.Compression, timeout,
			export.LogScheduleDelay, resourceAttributes,
			export.LogPipelineOptions{})
	}
	return a, nil
}

// ShutdownLogs sends the queued log records, for at most budget, and stops log export.
func (a *Agent) ShutdownLogs(budget time.Duration) {
	if a.Logs != nil {
		a.Logs.Shutdown(budget)
	}
}

// Flush sends the spans that ended before the call; true when all of them were accepted in time.
func (a *Agent) Flush(timeout time.Duration) bool {
	if a.queue.IsShutdown() {
		return false
	}
	failures, rejections := a.exporter.Failed(), a.exporter.Rejected()
	done := a.queue.Flush(timeout)
	return done && a.exporter.Failed() == failures && a.exporter.Rejected() == rejections &&
		a.exporter.Pending() == 0 && a.queue.Pending() == 0
}

// Status returns the export counters.
func (a *Agent) Status() Status {
	s := Status{
		Exported:  a.exporter.Exported(),
		Failed:    a.exporter.Failed(),
		Rejected:  a.exporter.Rejected(),
		Pending:   a.exporter.Pending() + int64(a.queue.Pending()),
		Refused:   a.admission.Refused(),
		Active:    int64(a.admission.Active()),
		Abandoned: a.admission.Abandoned(),
		Closed:    a.queue.IsShutdown(),

		RateLimited:  a.admission.RateLimited(),
		Paused:       a.admission.Paused(),
		QueueDropped: a.queue.Dropped(),
	}
	if a.Logs != nil {
		s.LogsEnabled = true
		s.LogsExported, s.LogsDropped, s.LogsFailed, s.LogsPending = a.Logs.Exported(), a.Logs.Dropped(), a.Logs.Failed(), a.Logs.Pending()
	}
	return s
}

// Update codes, the same as the other agents.
const (
	Updated = 0
	Invalid = 1
	Closed  = 3
)

// UpdateIngestCredential uses credential for later requests until the key file changes again.
func (a *Agent) UpdateIngestCredential(credential string) int {
	if a.queue.IsShutdown() {
		return Closed
	}
	if !core.IsValidCredential(credential) {
		return Invalid
	}
	a.keys.Override(credential)
	return Updated
}
