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
	// CredentialValidationUnavailable is the JSON "error" of the 503 LogDrop answers while it cannot check ingest keys
	// (trace-service restarting). Only this answer keeps a round for a later retry (contract §1 "Hata cevapları").
	CredentialValidationUnavailable = "credential_validation_unavailable"
	// LogHoldFirstWait is the first wait after that 503 when Retry-After is missing or unreadable.
	LogHoldFirstWait = 5 * time.Second
	// LogHoldLimit is how long a kept round is retried, counted from its first such 503; then it is dropped.
	LogHoldLimit = 2 * time.Minute
)

// LogHoldSteps are the waits after the second, third, fourth and later 503s of a kept round (the last one repeats).
var LogHoldSteps = []time.Duration{5 * time.Second, 10 * time.Second, 20 * time.Second, 40 * time.Second}

// LogPipeline sends WARN+ backend log records to <endpoint>/v1/logs, in memory only: a rate limit of 200 records per
// one-second window checked before a record is built, a queue of at most 2,048 records (overflow dropped), one worker
// goroutine that sends what is queued once per schedule delay (5 s; sooner only on Flush and shutdown) in at most 4
// requests of at most 1,000,000 bytes uncompressed (records beyond them in that round are dropped), one after another, with
// the trace exporter's retry schedule, and pauses after 429
// (Retry-After) and 403 logs-disabled during which records are dropped. Every record that is not delivered (rate
// limit, pause, full queue, over the round's 4 requests, failed request) counts as dropped and is reported by the next record's
// logdrop.dropped_records, together with the counts the lost records were carrying. It never blocks the logging
// goroutine and never touches the trace pipeline.
//
// HTTP 503 with the JSON error credential_validation_unavailable (LogDrop cannot check keys for a moment) does not drop
// the round: its undelivered requests are kept, still inside the 2,048-record queue bound, and sent again after
// Retry-After (5 s when missing or unreadable), then 5, 10, 20, 40, 40 … s; no other log request goes out meanwhile.
// 2 minutes after the round's first such 503 it is dropped and counted. Every other answer keeps its own handling.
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
	maxBytes    int
	signalName  LogSignal
	delay       time.Duration
	holdFirst   time.Duration
	holdSteps   []time.Duration
	holdLimit   time.Duration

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
	queuedBytes    int // of records that are still to be built
	wake           chan struct{}
	flushRequested int64
	flushed        int64
	flushedSignal  chan struct{}
	shutdown       bool
	done           chan struct{}
	// heldRecords counts the records of the kept round (under mu: the queue bound includes them).
	heldRecords int

	// held is the round waiting for its next attempt after a credential_validation_unavailable 503 (worker only).
	held *logRound
}

// logRequest is one encoded (and compressed) request of a round.
type logRequest struct {
	body    []byte
	records int64
	// carried sums the logdrop.dropped_records its records carry; lost again when the request is.
	carried int64
}

// logRound holds the requests of a round that are not delivered yet.
type logRound struct {
	requests []logRequest
	failures int
	since    time.Duration
	next     time.Duration
}

// LogPipelineOptions replace the clocks and sizes in tests; zero values are the defaults.
type LogPipelineOptions struct {
	Clock        func() time.Duration
	Wall         func() time.Time
	Retry        *RetrySchedule
	QueueSize    int
	RequestBytes int
	// QueueBytes bounds the Size of the records queued by AddPrepared; 0 is no bound.
	QueueBytes int
	// Signal names what is sent; the zero value is LogsSignal.
	Signal LogSignal
	// HoldFirstWait, HoldSteps and HoldLimit replace LogHoldFirstWait, LogHoldSteps and LogHoldLimit.
	HoldFirstWait time.Duration
	HoldSteps     []time.Duration
	HoldLimit     time.Duration
}

// LogSignal is what a pipeline sends, for its messages, and the reason of the 403 that turns it off for a project.
type LogSignal struct{ prefix, name, export, records, disabled string }

// The signals of the agent: backend logs, and the text of LLM calls.
var (
	LogsSignal    = LogSignal{"logs", "logs", "log export", "log records", LogsDisabledReason}
	LLMTextSignal = LogSignal{"llm-text", "LLM text", "LLM text export", "LLM texts", "llm-content-disabled"}
)

func capital(s string) string { return strings.ToUpper(s[:1]) + s[1:] }

// NewLogPipeline starts the worker.
func NewLogPipeline(transport Transport, keys *KeySource, diagnostics *diag.Diagnostics, compression string,
	timeout, scheduleDelay time.Duration, resource []core.SafeAttribute, options LogPipelineOptions) *LogPipeline {
	p := &LogPipeline{transport: transport, keys: keys, retry: options.Retry, diagnostics: diagnostics,
		gzip: compression == "gzip", timeout: timeout, resource: resource, clock: options.Clock, wall: options.Wall,
		maxQueue: options.QueueSize, maxRequest: options.RequestBytes, maxBytes: options.QueueBytes,
		signalName: options.Signal, delay: scheduleDelay,
		holdFirst: options.HoldFirstWait, holdSteps: options.HoldSteps, holdLimit: options.HoldLimit,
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
	if p.signalName == (LogSignal{}) {
		p.signalName = LogsSignal
	}
	if p.delay <= 0 {
		p.delay = LogScheduleDelay
	}
	if p.holdFirst <= 0 {
		p.holdFirst = LogHoldFirstWait
	}
	if len(p.holdSteps) == 0 {
		p.holdSteps = LogHoldSteps
	}
	if p.holdLimit <= 0 {
		p.holdLimit = LogHoldLimit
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
	if p.shutdown || len(p.records)+p.heldRecords >= p.maxQueue {
		p.drop(1)
		return
	}
	record.DroppedRecords = p.sinceExported.Swap(0)
	p.records = append(p.records, record)
}

// AddPrepared queues a record whose Build masks it later, or drops it when the queue is full, by number or by Size, or
// shut down.
func (p *LogPipeline) AddPrepared(record core.LogRecord) {
	record.ObservedUnixNano = p.wall().UnixNano()
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.shutdown || len(p.records)+p.heldRecords >= p.maxQueue || p.maxBytes > 0 && p.queuedBytes+record.Size > p.maxBytes {
		p.drop(1)
		return
	}
	p.queuedBytes += record.Size
	p.records = append(p.records, record)
}

// build gives the records of AddPrepared their attributes, and leaves out those without any.
func (p *LogPipeline) build(batch []core.LogRecord) []core.LogRecord {
	kept := batch[:0]
	for _, record := range batch {
		if record.Build != nil && !p.buildOne(&record) {
			p.pending.Add(-1)
			continue
		}
		kept = append(kept, record)
	}
	return kept
}

func (p *LogPipeline) buildOne(record *core.LogRecord) (built bool) {
	defer func() {
		if recover() != nil { // text the agent cannot read is not sent
			p.drop(1)
			built = false
		}
	}()
	record.Attributes = record.Build()
	record.Build = nil
	return len(record.Attributes) > 0
}

// Exported counts records LogDrop accepted.
func (p *LogPipeline) Exported() int64 { return p.exported.Load() }

// Dropped counts records that were not delivered: the rate limit, a pause, a full queue, records beyond a round's 4
// requests, a 429/403 logs-disabled answer and every failed request (Failed counts those again on their own).
func (p *LogPipeline) Dropped() int64 { return p.dropped.Load() }

// Failed counts records whose request failed (no answer after the retries, or an error status); they are in Dropped
// too.
func (p *LogPipeline) Failed() int64 { return p.failed.Load() }

// Pending counts queued records, records in a request being sent and the records of a kept round.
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
		p.waitForRound()
		p.mu.Lock()
		target := p.flushRequested
		stopping := p.shutdown
		drain := stopping || target != p.flushed
		p.mu.Unlock()
		retried := p.held != nil
		if retried {
			p.sendRound(p.held, stopping)
		}
		// After a kept round went out the queue waits for the next round, unless Flush or shutdown asks for it now.
		if p.held == nil && (!retried || drain) {
			p.sendQueued(drain, stopping)
		}
		p.mu.Lock()
		if p.held == nil {
			// A Flush finishes only when nothing it covers is kept for a retry any more.
			p.flushed = target
		}
		close(p.flushedSignal)
		p.flushedSignal = make(chan struct{})
		empty := len(p.records) == 0
		p.mu.Unlock()
		if stopping && empty && p.held == nil {
			return
		}
	}
}

// waitForRound waits for the schedule delay, or for the kept round's next attempt; Flush ends the first wait early,
// shutdown both.
func (p *LogPipeline) waitForRound() {
	delay := p.delay
	if p.held != nil {
		delay = max(p.held.next-p.retry.Now(), 0)
	}
	deadline := time.NewTimer(delay)
	defer deadline.Stop()
	for {
		p.mu.Lock()
		stopping := p.shutdown
		flushing := p.flushRequested != p.flushed
		p.mu.Unlock()
		if stopping || (flushing && p.held == nil) {
			return
		}
		select {
		case <-p.wake:
		case <-deadline.C:
			return
		}
	}
}

// sendQueued sends what is queued as one round; with drain (Flush, shutdown) also what was queued meanwhile, until a
// round is kept for a retry.
func (p *LogPipeline) sendQueued(drain, stopping bool) {
	for p.held == nil {
		p.mu.Lock()
		batch := p.records
		p.records = nil
		p.queuedBytes = 0
		p.pending.Add(int64(len(batch)))
		p.mu.Unlock()
		if len(batch) == 0 {
			return
		}
		batch = p.build(batch)
		if round := p.prepareRound(batch); round != nil {
			p.sendRound(round, stopping)
		}
		if !drain {
			return
		}
	}
}

func carried(records []core.LogRecord) int64 {
	var n int64
	for i := range records {
		n += records[i].DroppedRecords
	}
	return n
}

// prepareRound encodes a batch into at most 4 requests of at most maxRequest bytes; the records beyond them are
// dropped (with the counts they carry) and the first record of a later round reports them.
func (p *LogPipeline) prepareRound(batch []core.LogRecord) (round *logRound) {
	defer func() {
		if recover() != nil {
			p.lose(int64(len(batch)), carried(batch), true)
			p.pending.Add(-int64(len(batch)))
			round = nil
		}
	}()
	requests, left := EncodeLogRequests(batch, p.resource, p.maxRequest, LogRequestsPerRound)
	if left > 0 {
		p.lose(int64(left), carried(batch[len(batch)-left:]), false)
		p.pending.Add(-int64(left))
	}
	round = &logRound{requests: make([]logRequest, len(requests))}
	start := 0
	for i, request := range requests {
		round.requests[i] = logRequest{body: p.compress(request.Body), records: int64(request.Records),
			carried: carried(batch[start : start+request.Records])}
		start += request.Records
	}
	return round
}

// sendRound sends the round's requests in order. A credential_validation_unavailable 503 keeps the rest for a later
// attempt (or drops them at shutdown and after the hold limit); any other outcome settles that request alone.
func (p *LogPipeline) sendRound(round *logRound, stopping bool) {
	defer func() {
		if recover() != nil {
			p.giveUp(round)
		}
	}()
	for len(round.requests) > 0 {
		request := round.requests[0]
		keep, retryAfter := p.export(request)
		if keep {
			now := p.retry.Now()
			if round.failures == 0 {
				round.since = now
			}
			round.failures++
			if stopping || p.retry.Stopped() || now-round.since >= p.holdLimit {
				p.giveUp(round)
				p.diagnostics.Warn(p.signalName.prefix+"-unavailable-dropped", "LogDrop stayed unavailable (HTTP 503). The kept "+p.signalName.records+" were dropped.")
				return
			}
			round.next = min(now+p.holdDelay(round.failures, retryAfter), round.since+p.holdLimit)
			p.keep(round)
			p.diagnostics.Warn(p.signalName.prefix+"-unavailable", "LogDrop is unavailable for a moment (HTTP 503). "+capital(p.signalName.records)+" are kept and sent again for up to 2 minutes.")
			return
		}
		round.requests = round.requests[1:]
		p.pending.Add(-request.records)
	}
	p.release()
}

// holdDelay is the wait after the failures-th credential_validation_unavailable 503 of a round: Retry-After the
// first time (holdFirst when missing or unreadable), then the steps, the last one repeating.
func (p *LogPipeline) holdDelay(failures int, retryAfter string) time.Duration {
	if failures <= 1 {
		if d, ok := parseRetryAfter(retryAfter, p.wall()); ok {
			return d
		}
		return p.holdFirst
	}
	return p.holdSteps[min(failures-2, len(p.holdSteps)-1)]
}

// keep makes round the kept round; the queue bound counts its records, and queued records beyond the bound (the
// newest) are dropped.
func (p *LogPipeline) keep(round *logRound) {
	var n int
	for _, request := range round.requests {
		n += int(request.records)
	}
	p.held = round
	p.mu.Lock()
	defer p.mu.Unlock()
	p.heldRecords = n
	if over := len(p.records) + n - p.maxQueue; over > 0 {
		over = min(over, len(p.records))
		cut := p.records[len(p.records)-over:]
		p.lose(int64(over), carried(cut), false)
		for i := range cut {
			p.queuedBytes -= cut[i].Size
		}
		p.records = p.records[:len(p.records)-over]
	}
}

func (p *LogPipeline) release() {
	p.held = nil
	p.mu.Lock()
	p.heldRecords = 0
	p.mu.Unlock()
}

// giveUp drops what is left of round, with the counts its records carry.
func (p *LogPipeline) giveUp(round *logRound) {
	for _, request := range round.requests {
		p.lose(request.records, request.carried, true)
		p.pending.Add(-request.records)
	}
	round.requests = nil
	p.release()
}

// lose drops n records that were queued, as failed or not; the next record queued reports them together with the
// drop counts they were carrying, which would be lost otherwise.
func (p *LogPipeline) lose(n, carriedCounts int64, failed bool) {
	if failed {
		p.failed.Add(n)
	}
	p.dropped.Add(n)
	p.sinceExported.Add(n + carriedCounts)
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

// export sends one request: retried like the trace exporter on no response and 502/503/504; 429 and 403
// logs-disabled pause log sending and drop the request. True (with the answer's Retry-After) when the answer was a 503
// credential_validation_unavailable: the request is neither delivered nor counted, the caller keeps it.
func (p *LogPipeline) export(request logRequest) (bool, string) {
	body, n := request.body, request.records
	if p.Paused() {
		p.lose(n, request.carried, false)
		return false, ""
	}
	if p.keys.Current() == "" {
		p.diagnostics.Warn(p.signalName.prefix+"-key-missing", "LogDrop ingest key is not available. "+capital(p.signalName.export)+" skipped.")
		p.lose(n, request.carried, true)
		return false, ""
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
			if attempt.Status == 503 && attempt.Error == CredentialValidationUnavailable {
				return true, attempt.RetryAfter
			}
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
	p.result(last, n, request.carried)
	return false, ""
}

func (p *LogPipeline) result(last *Attempt, n, carriedCounts int64) {
	if last == nil {
		p.lose(n, carriedCounts, true)
		return
	}
	if !last.Answered() {
		p.diagnostics.Warn(p.signalName.prefix+"-unreachable", "LogDrop is not reachable. "+capital(p.signalName.export)+" failed.")
		p.diagnostics.Debug(capital(p.signalName.export) + " failed: " + last.Code + ".")
		p.lose(n, carriedCounts, true)
		return
	}
	status, s := last.Status, p.signalName
	switch {
	case status >= 200 && status < 300:
		p.exported.Add(n)
		return
	case status == 429:
		d := RetryAfter(last.RetryAfter, p.wall())
		p.pause(d)
		p.lose(n, carriedCounts, false)
		p.diagnostics.Warn(s.prefix+"-http-429", fmt.Sprintf("LogDrop rate-limited %s (HTTP 429). %s are dropped for %d s.", s.export, capital(s.records), int64(d/time.Second)))
		return
	case status == 403 && strings.EqualFold(strings.TrimSpace(last.Reason), s.disabled):
		p.pause(LogsDisabledPause)
		p.lose(n, carriedCounts, false)
		p.diagnostics.Warn(s.prefix+"-disabled", fmt.Sprintf("LogDrop does not accept %s for this project (HTTP 403 %s). %s are dropped for 10 minutes.", s.name, s.disabled, capital(s.records)))
		return
	case status == 401 || status == 403:
		p.keys.Rejected()
		p.diagnostics.Warn(fmt.Sprintf("%s-http-%d", s.prefix, status), fmt.Sprintf("LogDrop refused %s (HTTP %d). Check the ingest key and the project's settings.", s.export, status))
	case status == 400:
		p.diagnostics.Warn(s.prefix+"-http-400", "LogDrop refused a batch of "+s.records+" as invalid (HTTP 400). It was dropped, not retried.")
	default:
		p.diagnostics.Warn(fmt.Sprintf("%s-http-%d", s.prefix, status), fmt.Sprintf("LogDrop rejected %s (HTTP %d).", s.export, status))
	}
	p.lose(n, carriedCounts, true)
}

// RetryAfter reads a Retry-After header: delta-seconds or an HTTP date; 60 s when missing or unparsable; at most
// 1 hour.
func RetryAfter(value string, now time.Time) time.Duration {
	if d, ok := parseRetryAfter(value, now); ok {
		return d
	}
	return DefaultRetryAfter
}

// parseRetryAfter reads delta-seconds or an HTTP date, at most 1 hour; false when missing or unreadable.
func parseRetryAfter(value string, now time.Time) (time.Duration, bool) {
	value = strings.TrimSpace(value)
	if value == "" {
		return 0, false
	}
	if strings.Trim(value, "0123456789") == "" {
		seconds, err := strconv.ParseInt(value, 10, 64)
		if err != nil || seconds > int64(MaxRetryAfter/time.Second) {
			return MaxRetryAfter, true
		}
		return time.Duration(seconds) * time.Second, true
	}
	at, err := http.ParseTime(value)
	if err != nil {
		return 0, false
	}
	return min(max(at.Sub(now), 0), MaxRetryAfter), true
}

// Flush sends the records queued before the call; false when that did not finish in time (also while a round is kept
// after a credential_validation_unavailable 503: it waits for that round, which keeps its retry schedule).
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

// Shutdown sends what is queued, for at most budget (ShutdownBudget when 0), then stops. A kept round gets one last
// attempt at once and is dropped (and counted) when that fails too.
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
