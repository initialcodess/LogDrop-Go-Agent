package export

import (
	"bytes"
	"compress/gzip"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/initialcodess/LogDrop-Go-Agent/internal/core"
	"github.com/initialcodess/LogDrop-Go-Agent/internal/diag"
)

// Log export bounds and pauses (conformance/logs/log-export.json).
const (
	LogQueueSize        = 2048
	LogScheduleDelay    = 5 * time.Second
	LogRequestBytes     = 1_000_000
	LogRequestsPerRound = 4
	LogRateWindow       = time.Second
	DefaultRetryAfter   = 60 * time.Second
	MaxRetryAfter       = time.Hour
	LogsDisabledPause   = 10 * time.Minute
	LogsDisabledReason  = "logs-disabled"
)

// LogPipeline sends WARN+ backend log records to <endpoint>/v1/logs, in memory only: a rate limit of 200 records per
// one-second window checked before a record is built, a queue of at most 2,048 records (overflow dropped), one worker
// goroutine that sends what is queued once per schedule delay (5 s; sooner only on Flush and shutdown) in at most 4
// requests of at most 1,000,000 bytes uncompressed (records beyond them in that round are dropped), one after another, with
// the trace exporter's retry schedule, and pauses after 429
// (Retry-After) and 403 logs-disabled during which records are dropped. Every record that is not delivered (rate
// limit, pause, full queue, over the round's 4 requests, failed request) counts as dropped and is reported by the next record's
// logdrop.dropped_records. It never blocks the logging goroutine and never touches the trace pipeline.
type LogPipeline struct {
	transport   Transport
	keys        *KeySource
	retry       *RetrySchedule
	diagnostics *diag.Diagnostics
	gzip        bool
	timeout     time.Duration
	resource    []core.SafeAttribute
	clock       func() time.Duration
	wall        func() time.Time
	maxQueue    int
	maxRequest  int
	delay       time.Duration

	windowMu    sync.Mutex
	window      int64
	windowCount int

	pausedUntil   atomic.Int64
	sinceExported atomic.Int64
	dropped       atomic.Int64
	exported      atomic.Int64
	failed        atomic.Int64
	pending       atomic.Int64

	mu             sync.Mutex
	records        []core.LogRecord
	wake           chan struct{}
	flushRequested int64
	flushed        int64
	flushedSignal  chan struct{}
	shutdown       bool
	done           chan struct{}
}

// LogPipelineOptions replace the clocks and sizes in tests; zero values are the defaults.
type LogPipelineOptions struct {
	Clock        func() time.Duration
	Wall         func() time.Time
	Retry        *RetrySchedule
	QueueSize    int
	RequestBytes int
}

// NewLogPipeline starts the worker.
func NewLogPipeline(transport Transport, keys *KeySource, diagnostics *diag.Diagnostics, compression string,
	timeout, scheduleDelay time.Duration, resource []core.SafeAttribute, options LogPipelineOptions) *LogPipeline {
	p := &LogPipeline{transport: transport, keys: keys, retry: options.Retry, diagnostics: diagnostics,
		gzip: compression == "gzip", timeout: timeout, resource: resource, clock: options.Clock, wall: options.Wall,
		maxQueue: options.QueueSize, maxRequest: options.RequestBytes, delay: scheduleDelay,
		wake: make(chan struct{}, 1), flushedSignal: make(chan struct{}), done: make(chan struct{})}
	if p.clock == nil {
		p.clock = diag.Monotonic
	}
	if p.wall == nil {
		p.wall = time.Now
	}
	if p.retry == nil {
		p.retry = NewRetrySchedule(nil, nil, 0)
	}
	if p.maxQueue <= 0 {
		p.maxQueue = LogQueueSize
	}
	if p.maxRequest <= 0 {
		p.maxRequest = LogRequestBytes
	}
	if p.delay <= 0 {
		p.delay = LogScheduleDelay
	}
	p.window = -1
	go p.run()
	return p
}

func (p *LogPipeline) drop(n int64) {
	p.dropped.Add(n)
	p.sinceExported.Add(n)
}

// Paused reports a pause after 429 or 403 logs-disabled.
func (p *LogPipeline) Paused() bool { return int64(p.clock()) < p.pausedUntil.Load() }

func (p *LogPipeline) pause(d time.Duration) {
	until := int64(p.clock() + d)
	for {
		current := p.pausedUntil.Load()
		if until <= current || p.pausedUntil.CompareAndSwap(current, until) {
			return
		}
	}
}

// Admit decides, before a record is built, whether it may be sent: false (and counted) while paused or when this
// one-second window already holds 200 records.
func (p *LogPipeline) Admit() bool {
	if p.Paused() {
		p.drop(1)
		return false
	}
	window := int64(p.clock() / LogRateWindow)
	p.windowMu.Lock()
	if window != p.window {
		p.window, p.windowCount = window, 0
	}
	ok := p.windowCount < core.LogRecordsPerSecond
	if ok {
		p.windowCount++
	}
	p.windowMu.Unlock()
	if !ok {
		p.drop(1)
	}
	return ok
}

// Add masks raw and queues it, or drops it when the queue is full or shut down. The record carries the drops since
// the previous record that was queued.
func (p *LogPipeline) Add(raw *core.RawLogRecord) {
	record := core.PrepareLog(raw, p.wall().UnixNano())
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.shutdown || len(p.records) >= p.maxQueue {
		p.drop(1)
		return
	}
	record.DroppedRecords = p.sinceExported.Swap(0)
	p.records = append(p.records, record)
}

// Exported counts records LogDrop accepted.
func (p *LogPipeline) Exported() int64 { return p.exported.Load() }

// Dropped counts records that were not delivered: the rate limit, a pause, a full queue, records beyond a round's 4
// requests, a 429/403 logs-disabled answer and every failed request (Failed counts those again on their own).
func (p *LogPipeline) Dropped() int64 { return p.dropped.Load() }

// Failed counts records whose request failed (no answer after the retries, or an error status); they are in Dropped
// too.
func (p *LogPipeline) Failed() int64 { return p.failed.Load() }

// Pending counts queued records and records in a request being sent.
func (p *LogPipeline) Pending() int64 {
	p.mu.Lock()
	defer p.mu.Unlock()
	return int64(len(p.records)) + p.pending.Load()
}

func (p *LogPipeline) signal() {
	select {
	case p.wake <- struct{}{}:
	default:
	}
}

func (p *LogPipeline) run() {
	defer close(p.done)
	for {
		deadline := time.NewTimer(p.delay)
		for {
			p.mu.Lock()
			idle := !p.shutdown && p.flushRequested == p.flushed
			p.mu.Unlock()
			if !idle {
				break
			}
			select {
			case <-p.wake:
				continue
			case <-deadline.C:
			}
			break
		}
		deadline.Stop()
		p.mu.Lock()
		target := p.flushRequested
		stopping := p.shutdown
		drain := stopping || target != p.flushed
		p.mu.Unlock()
		p.sendQueued(drain)
		p.mu.Lock()
		p.flushed = target
		close(p.flushedSignal)
		p.flushedSignal = make(chan struct{})
		empty := len(p.records) == 0
		p.mu.Unlock()
		if stopping && empty {
			return
		}
	}
}

// sendQueued sends what is queued, split into requests of at most maxRequest bytes; with drain (Flush, shutdown) also
// what was queued meanwhile.
func (p *LogPipeline) sendQueued(drain bool) {
	for {
		p.mu.Lock()
		batch := p.records
		p.records = nil
		p.pending.Add(int64(len(batch)))
		p.mu.Unlock()
		if len(batch) == 0 {
			return
		}
		p.exportSafely(batch)
		if !drain {
			return
		}
	}
}

func (p *LogPipeline) exportSafely(batch []core.LogRecord) {
	remaining := int64(len(batch))
	defer func() {
		if recover() != nil {
			p.fail(remaining)
		}
		p.pending.Add(-int64(len(batch)))
	}()
	requests, left := EncodeLogRequests(batch, p.resource, p.maxRequest, LogRequestsPerRound)
	if left > 0 {
		// Records beyond the round's requests are dropped; the first record of the next round reports them.
		p.drop(int64(left))
		remaining -= int64(left)
	}
	for _, request := range requests {
		n := int64(request.Records)
		p.export(p.compress(request.Body), n)
		remaining -= n
	}
}

// fail counts records whose request failed; they are dropped records too.
func (p *LogPipeline) fail(n int64) {
	p.failed.Add(n)
	p.drop(n)
}

func (p *LogPipeline) compress(serialized []byte) []byte {
	if !p.gzip {
		return serialized
	}
	var buffer bytes.Buffer
	w := gzip.NewWriter(&buffer)
	_, _ = w.Write(serialized)
	_ = w.Close()
	return buffer.Bytes()
}

// export sends one request of n records: retried like the trace exporter on no response and 502/503/504; 429 and 403
// logs-disabled pause log sending and drop the request.
func (p *LogPipeline) export(body []byte, n int64) {
	if p.Paused() {
		p.drop(n)
		return
	}
	if p.keys.Current() == "" {
		p.diagnostics.Warn("logs-key-missing", "LogDrop ingest key is not available. Log export skipped.")
		p.fail(n)
		return
	}
	var window *time.Duration
	retries, answered := 0, 0
	var answeredSince *time.Duration
	resentAfterWrite := false
	var last *Attempt
	for {
		if window != nil && p.retry.WindowOver(*window) {
			break
		}
		key := p.keys.Current()
		if key == "" {
			break
		}
		attemptStart := p.retry.Now()
		if window == nil {
			started := attemptStart
			window = &started
		}
		attempt := p.transport.Send(body, key)
		last = &attempt
		if attempt.Answered() {
			if attempt.Status == 502 || attempt.Status == 503 || attempt.Status == 504 {
				answered++
				if answeredSince == nil {
					since := attemptStart
					answeredSince = &since
				}
				if delay, ok := p.retry.AnswerDelay(*answeredSince, p.timeout, *window, answered); ok && p.retry.Wait(delay, false) {
					continue
				}
			}
			break
		}
		if attempt.NoResponse && !p.retry.Stopped() {
			timedOutAfterWrite := attempt.Code == "LOGDROP_TIMEOUT" && attempt.AfterWrite
			if !(timedOutAfterWrite && resentAfterWrite) {
				if delay, ok := p.retry.Delay(*window, retries); ok {
					if timedOutAfterWrite {
						resentAfterWrite = true
					}
					retries++
					if p.retry.Wait(delay, true) {
						continue
					}
				}
			}
		}
		break
	}
	p.result(last, n)
}

func (p *LogPipeline) result(last *Attempt, n int64) {
	if last == nil {
		p.fail(n)
		return
	}
	if !last.Answered() {
		p.diagnostics.Warn("logs-unreachable", "LogDrop is not reachable. Log export failed.")
		p.diagnostics.Debug("Log export failed: " + last.Code + ".")
		p.fail(n)
		return
	}
	status := last.Status
	switch {
	case status >= 200 && status < 300:
		p.exported.Add(n)
		return
	case status == 429:
		d := RetryAfter(last.RetryAfter, p.wall())
		p.pause(d)
		p.drop(n)
		p.diagnostics.Warn("logs-http-429", fmt.Sprintf("LogDrop rate-limited log export (HTTP 429). Log records are dropped for %d s.", int64(d/time.Second)))
		return
	case status == 403 && strings.EqualFold(strings.TrimSpace(last.Reason), LogsDisabledReason):
		p.pause(LogsDisabledPause)
		p.drop(n)
		p.diagnostics.Warn("logs-disabled", "LogDrop does not accept logs for this project (HTTP 403 logs-disabled). Log records are dropped for 10 minutes.")
		return
	case status == 401 || status == 403:
		p.keys.Rejected()
		p.diagnostics.Warn(fmt.Sprintf("logs-http-%d", status), fmt.Sprintf("LogDrop refused log export (HTTP %d). Check the ingest key and the project's settings.", status))
	case status == 400:
		p.diagnostics.Warn("logs-http-400", "LogDrop refused a log batch as invalid (HTTP 400). Its records were dropped, not retried.")
	default:
		p.diagnostics.Warn(fmt.Sprintf("logs-http-%d", status), fmt.Sprintf("LogDrop rejected log export (HTTP %d).", status))
	}
	p.fail(n)
}

// RetryAfter reads a Retry-After header: delta-seconds or an HTTP date; 60 s when missing or unparsable; at most
// 1 hour.
func RetryAfter(value string, now time.Time) time.Duration {
	value = strings.TrimSpace(value)
	if value == "" {
		return DefaultRetryAfter
	}
	if strings.Trim(value, "0123456789") == "" {
		seconds, err := strconv.ParseInt(value, 10, 64)
		if err != nil || seconds > int64(MaxRetryAfter/time.Second) {
			return MaxRetryAfter
		}
		return time.Duration(seconds) * time.Second
	}
	at, err := http.ParseTime(value)
	if err != nil {
		return DefaultRetryAfter
	}
	return min(max(at.Sub(now), 0), MaxRetryAfter)
}

// Flush sends the records queued before the call; false when that did not finish in time.
func (p *LogPipeline) Flush(timeout time.Duration) bool {
	deadline := time.NewTimer(timeout)
	defer deadline.Stop()
	p.mu.Lock()
	if p.shutdown {
		p.mu.Unlock()
		return false
	}
	p.flushRequested++
	target := p.flushRequested
	p.signal()
	for p.flushed < target {
		signal := p.flushedSignal
		p.mu.Unlock()
		select {
		case <-signal:
		case <-deadline.C:
			return false
		}
		p.mu.Lock()
	}
	p.mu.Unlock()
	return true
}

// Shutdown sends what is queued, for at most budget (ShutdownBudget when 0), then stops.
func (p *LogPipeline) Shutdown(budget time.Duration) {
	if budget <= 0 {
		budget = ShutdownBudget
	}
	p.mu.Lock()
	if p.shutdown {
		p.mu.Unlock()
		return
	}
	p.shutdown = true
	p.signal()
	p.mu.Unlock()
	p.retry.Closing()
	select {
	case <-p.done:
	case <-time.After(budget):
	}
	p.retry.Stop()
	p.transport.Close()
}

// IsShutdown reports a stopped pipeline.
func (p *LogPipeline) IsShutdown() bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.shutdown
}

// String never shows the key.
func (p *LogPipeline) String() string { return "LogPipeline(redacted)" }
