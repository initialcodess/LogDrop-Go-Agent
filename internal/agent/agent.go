package agent

import (
	"fmt"
	"sync"
	"time"

	"github.com/initialcodess/LogDrop-Go-Agent/internal/core"
	"github.com/initialcodess/LogDrop-Go-Agent/internal/diag"
	"github.com/initialcodess/LogDrop-Go-Agent/internal/export"
	"github.com/initialcodess/LogDrop-Go-Agent/internal/llmtext"
	"go.opentelemetry.io/otel/sdk/resource"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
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
	// LLMText is nil unless LOGDROP_LLM_CONTENT_ENABLED=true.
	LLMText *export.LogPipeline
}

// Status holds the export counters.
type Status struct {
	Exported, Failed, Rejected, Pending, Refused, Active, Abandoned int64
	Closed                                                          bool
	LogsEnabled                                                     bool
	LogsExported, LogsDropped, LogsFailed, LogsPending              int64
	LLMTextEnabled                                                  bool
	TextsExported, TextsDropped, TextsFailed, TextsPending          int64
}

// New builds the pipeline from settings, or returns the reason it stays off. transport replaces the HTTP sender in
// tests.
func New(settings *Settings, diagnostics *diag.Diagnostics, transport export.Transport) (*Agent, error) {
	return NewWithLogs(settings, diagnostics, transport, nil)
}

// NewWithLogs is New with logTransport replacing the log export's HTTP sender in tests.
func NewWithLogs(settings *Settings, diagnostics *diag.Diagnostics, transport, logTransport export.Transport) (*Agent, error) {
	return NewWithText(settings, diagnostics, transport, logTransport, nil)
}

// NewWithText is NewWithLogs with textTransport replacing the LLM text export's HTTP sender in tests.
func NewWithText(settings *Settings, diagnostics *diag.Diagnostics, transport, logTransport, textTransport export.Transport) (*Agent, error) {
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
	admission := NewAdmission(settings.Limits.MaxActiveSpans, AbandonedSpan, func() {
		diagnostics.Warn("admission", "LogDrop active span limit reached. New spans are being refused.")
	}, nil)
	provider := sdktrace.NewTracerProvider(
		sdktrace.WithSampler(admission),
		sdktrace.WithSpanProcessor(NewProcessor(admission, settings.Limits, queue)),
		// LogDrop's identity is the exporter's own resource; the SDK's detectors and OTEL_RESOURCE_ATTRIBUTES are left out.
		sdktrace.WithResource(resource.Empty()),
	)
	logPipeline := func(endpoint string, transport export.Transport, options export.LogPipelineOptions) (*export.LogPipeline, error) {
		if transport == nil {
			sender, err := export.NewHTTPSender(endpoint, settings.Compression, timeout, settings.CAFile, Distribution+"/"+Version)
			if err != nil {
				return nil, fmt.Errorf("transport: %w", err)
			}
			transport = sender
		}
		return export.NewLogPipeline(transport, keys, diagnostics, settings.Compression, timeout, export.LogScheduleDelay,
			resourceAttributes, options), nil
	}
	var err error
	a := &Agent{Settings: settings, Provider: provider, admission: admission, queue: queue, exporter: exporter, keys: keys}
	if settings.LogsEnabled {
		// Same host, ingest key and resource as traces (service.version is LOGDROP_RELEASE; the agent reads no other
		// resource attributes); its own connection pool and retry schedule.
		if a.Logs, err = logPipeline(settings.LogsEndpoint, logTransport, export.LogPipelineOptions{}); err != nil {
			return nil, err
		}
	}
	if settings.LLMTextEnabled {
		if a.LLMText, err = logPipeline(settings.LLMTextEndpoint, textTransport, export.LogPipelineOptions{
			Signal: export.LLMTextSignal, QueueSize: llmtext.QueueRecords, QueueBytes: llmtext.QueueBytes}); err != nil {
			return nil, err
		}
	}
	return a, nil
}

// ShutdownLogs sends the queued log records and LLM texts, for at most budget, and stops their export.
func (a *Agent) ShutdownLogs(budget time.Duration) {
	var wg sync.WaitGroup
	for _, p := range []*export.LogPipeline{a.Logs, a.LLMText} {
		if p != nil {
			wg.Go(func() { p.Shutdown(budget) })
		}
	}
	wg.Wait()
}

// FlushLogs sends the log records and LLM texts queued before the call, for at most timeout.
func (a *Agent) FlushLogs(timeout time.Duration) {
	var wg sync.WaitGroup
	for _, p := range []*export.LogPipeline{a.Logs, a.LLMText} {
		if p != nil {
			wg.Go(func() { p.Flush(timeout) })
		}
	}
	wg.Wait()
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
	}
	if a.Logs != nil {
		s.LogsEnabled = true
		s.LogsExported, s.LogsDropped, s.LogsFailed, s.LogsPending = a.Logs.Exported(), a.Logs.Dropped(), a.Logs.Failed(), a.Logs.Pending()
	}
	if a.LLMText != nil {
		s.LLMTextEnabled = true
		s.TextsExported, s.TextsDropped, s.TextsFailed, s.TextsPending = a.LLMText.Exported(), a.LLMText.Dropped(), a.LLMText.Failed(), a.LLMText.Pending()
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
