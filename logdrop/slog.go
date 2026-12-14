package logdrop

import (
	"bytes"
	"context"
	"fmt"
	"log"
	"log/slog"
	"math"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/initialcodess/LogDrop-Go-Agent/internal/agent"
	"github.com/initialcodess/LogDrop-Go-Agent/internal/core"
	"github.com/initialcodess/LogDrop-Go-Agent/internal/export"
	"go.opentelemetry.io/otel/trace"
)

// logs is the running log export, nil unless Start ran with LOGDROP_LOGS_ENABLED=true.
var logs atomic.Pointer[export.LogPipeline]

// LoggerKey is the slog attribute whose string value names the logger (the OpenTelemetry instrumentation scope), as
// in slog.With(logdrop.LoggerKey, "payments"). It is not exported as an attribute. Without it the scope is log/slog.
const LoggerKey = "logger"

const defaultScope = "log/slog"

// SlogHandler returns a log/slog handler that sends WARN and higher records to LogDrop, masked, and passes every record
// to next unchanged, so local logging keeps working. One line after Start:
//
//	defer logdrop.Start()()
//	slog.SetDefault(slog.New(logdrop.SlogHandler(slog.Default().Handler())))
//
// Without LOGDROP_LOGS_ENABLED=true it returns next itself, so log export costs nothing. Records logged with a context
// (slog.WarnContext, slog.ErrorContext, Logger.Log) inside a span carry its trace and span IDs. An attribute keyed err
// or error whose value is an error becomes exception.type (its Go type), exception.message and, when the error formats
// one with %+v, exception.stacktrace. Group attributes are flattened with dots (http.method).
func SlogHandler(next slog.Handler) slog.Handler {
	if next == nil {
		next = slog.DiscardHandler
	}
	if _, ok := next.(*slogHandler); ok {
		return next
	}
	if !agent.LogsEnabled(map[string]string{"LOGDROP_LOGS_ENABLED": os.Getenv("LOGDROP_LOGS_ENABLED")}) {
		return next
	}
	if fmt.Sprintf("%T", next) == "*slog.defaultHandler" {
		// slog.SetDefault sends the log package's output to the new default handler; slog's own default handler writes
		// through the log package, so it would call itself. Write the same lines to the log package's writer instead.
		next = newStdLogHandler(next)
	}
	return &slogHandler{next: next}
}

// NewSlogHandler returns a handler that only sends WARN and higher records to LogDrop (no local output), for a
// service that combines handlers itself; without LOGDROP_LOGS_ENABLED=true it discards everything.
func NewSlogHandler() slog.Handler { return SlogHandler(slog.DiscardHandler) }

type presetAttr struct {
	prefix string
	attr   slog.Attr
}

type slogHandler struct {
	next   slog.Handler
	preset []presetAttr
	prefix string
}

func (h *slogHandler) Enabled(ctx context.Context, level slog.Level) bool {
	return (level >= slog.LevelWarn && logs.Load() != nil) || h.next.Enabled(ctx, level)
}

func (h *slogHandler) Handle(ctx context.Context, r slog.Record) error {
	if r.Level >= slog.LevelWarn {
		if p := logs.Load(); p != nil && p.Admit() {
			h.send(ctx, p, r)
		}
	}
	if h.next.Enabled(ctx, r.Level) {
		return h.next.Handle(ctx, r)
	}
	return nil
}

func (h *slogHandler) send(ctx context.Context, p *export.LogPipeline, r slog.Record) {
	defer func() { _ = recover() }() // log export never fails the service
	raw := buildRecord(ctx, r, h.preset, h.prefix)
	p.Add(&raw)
}

func (h *slogHandler) WithAttrs(attrs []slog.Attr) slog.Handler {
	if len(attrs) == 0 {
		return h
	}
	preset := make([]presetAttr, len(h.preset), len(h.preset)+len(attrs))
	copy(preset, h.preset)
	for _, a := range attrs {
		preset = append(preset, presetAttr{prefix: h.prefix, attr: a})
	}
	return &slogHandler{next: h.next.WithAttrs(attrs), preset: preset, prefix: h.prefix}
}

func (h *slogHandler) WithGroup(name string) slog.Handler {
	if name == "" {
		return h
	}
	return &slogHandler{next: h.next.WithGroup(name), preset: h.preset, prefix: h.prefix + name + "."}
}

// Severity maps a slog level to the OpenTelemetry severity: Warn 13, Error 17, Error+4 and higher 21.
func severity(level slog.Level) (int, string) {
	switch {
	case level >= slog.LevelError+4:
		return 21, "FATAL"
	case level >= slog.LevelError:
		return 17, "ERROR"
	default:
		return 13, "WARN"
	}
}

type item struct {
	key   string
	value slog.Value
	err   error
}

type collector struct {
	items []item
	scope string
}

func (c *collector) add(prefix string, a slog.Attr) {
	a.Value = a.Value.Resolve()
	if a.Key == "" && a.Value.Kind() != slog.KindGroup {
		return
	}
	if a.Value.Kind() == slog.KindGroup {
		group := a.Value.Group()
		if a.Key != "" {
			prefix += a.Key + "."
		}
		for _, g := range group {
			c.add(prefix, g)
		}
		return
	}
	if prefix == "" && a.Key == LoggerKey && a.Value.Kind() == slog.KindString {
		if c.scope == "" {
			c.scope = a.Value.String()
		}
		return
	}
	entry := item{key: prefix + a.Key, value: a.Value}
	if a.Value.Kind() == slog.KindAny {
		if err, ok := a.Value.Any().(error); ok && err != nil {
			entry.err = err
		}
	}
	c.items = append(c.items, entry)
}

func isErrorKey(key string) bool {
	if i := strings.LastIndexByte(key, '.'); i >= 0 {
		key = key[i+1:]
	}
	return strings.EqualFold(key, "err") || strings.EqualFold(key, "error")
}

func buildRecord(ctx context.Context, r slog.Record, preset []presetAttr, prefix string) core.RawLogRecord {
	number, text := severity(r.Level)
	when := r.Time
	if when.IsZero() {
		when = time.Now()
	}
	raw := core.RawLogRecord{TimeUnixNano: when.UnixNano(), SeverityNumber: number, SeverityText: text, Body: r.Message}
	if ctx != nil {
		if sc := trace.SpanContextFromContext(ctx); sc.IsValid() {
			raw.HasSpan, raw.TraceID, raw.SpanID, raw.TraceFlags = true, sc.TraceID(), sc.SpanID(), byte(sc.TraceFlags())
		}
	}
	c := &collector{}
	for _, p := range preset {
		c.add(p.prefix, p.attr)
	}
	r.Attrs(func(a slog.Attr) bool {
		c.add(prefix, a)
		return true
	})
	raw.Scope = c.scope
	if raw.Scope == "" {
		raw.Scope = defaultScope
	}
	// The exception: the first error under err or error, else the first error value.
	exception := -1
	for i, it := range c.items {
		if it.err != nil && isErrorKey(it.key) {
			exception = i
			break
		}
	}
	if exception < 0 {
		for i, it := range c.items {
			if it.err != nil {
				exception = i
				break
			}
		}
	}
	if exception >= 0 {
		err := c.items[exception].err
		raw.HasException = true
		raw.ExceptionType = fmt.Sprintf("%T", err)
		raw.ExceptionMessage = fmt.Sprint(err)
		if _, ok := err.(fmt.Formatter); ok {
			if detailed := fmt.Sprintf("%+v", err); detailed != raw.ExceptionMessage && strings.Contains(detailed, "\n") {
				raw.ExceptionStacktrace = detailed
			}
		}
		c.items = append(c.items[:exception:exception], c.items[exception+1:]...)
	}
	kept := min(len(c.items), core.LogAttributesPerRecord)
	raw.Attributes = make([]core.RawLogAttribute, 0, kept)
	for _, it := range c.items[:kept] {
		raw.Attributes = append(raw.Attributes, core.RawLogAttribute{Key: it.key, Value: attributeValue(it)})
	}
	raw.MoreAttributes = len(c.items) - kept
	return raw
}

func attributeValue(it item) any {
	v := it.value
	switch v.Kind() {
	case slog.KindString:
		return v.String()
	case slog.KindInt64:
		return v.Int64()
	case slog.KindUint64:
		if u := v.Uint64(); u <= math.MaxInt64 {
			return int64(u)
		}
		return strconv.FormatUint(v.Uint64(), 10)
	case slog.KindFloat64:
		return v.Float64()
	case slog.KindBool:
		return v.Bool()
	case slog.KindDuration:
		return v.Duration().String()
	case slog.KindTime:
		return v.Time().Format(time.RFC3339Nano)
	}
	if it.err != nil {
		return fmt.Sprint(it.err)
	}
	return fmt.Sprint(v.Any())
}

// stdLogHandler writes the lines of slog's default handler ("WARN message key=value") to the log package's writer,
// prefix and flags as they were when SlogHandler was called.
type stdLogHandler struct {
	original slog.Handler
	logger   *log.Logger
	location int
	ops      []handlerOp
}

type handlerOp struct {
	group string
	attrs []slog.Attr
}

func newStdLogHandler(original slog.Handler) *stdLogHandler {
	flags := log.Flags()
	location := flags & (log.Lshortfile | log.Llongfile)
	return &stdLogHandler{original: original, logger: log.New(log.Writer(), log.Prefix(), flags&^(log.Lshortfile|log.Llongfile)),
		location: location}
}

// Enabled follows slog.SetLogLoggerLevel, like slog's default handler.
func (h *stdLogHandler) Enabled(ctx context.Context, level slog.Level) bool {
	return h.original.Enabled(ctx, level)
}

func (h *stdLogHandler) Handle(ctx context.Context, r slog.Record) error {
	var attrs bytes.Buffer
	handling, builtins := false, 0
	var text slog.Handler = slog.NewTextHandler(&attrs, &slog.HandlerOptions{Level: slog.Level(math.MinInt),
		ReplaceAttr: func(groups []string, a slog.Attr) slog.Attr {
			// The record's level and message come first; they are written in front instead.
			if handling && builtins < 2 && len(groups) == 0 {
				builtins++
				return slog.Attr{}
			}
			return a
		}})
	for _, op := range h.ops {
		if op.group != "" {
			text = text.WithGroup(op.group)
		} else {
			text = text.WithAttrs(op.attrs)
		}
	}
	plain := r.Clone()
	plain.Time = time.Time{}
	handling = true
	if err := text.Handle(ctx, plain); err != nil {
		return err
	}
	var line strings.Builder
	if h.location != 0 && r.PC != 0 {
		frame, _ := runtime.CallersFrames([]uintptr{r.PC}).Next()
		file := frame.File
		if h.location&log.Lshortfile != 0 {
			file = filepath.Base(file)
		}
		line.WriteString(file + ":" + strconv.Itoa(frame.Line) + ": ")
	}
	line.WriteString(r.Level.String())
	line.WriteByte(' ')
	line.WriteString(r.Message)
	if rest := strings.TrimSuffix(attrs.String(), "\n"); rest != "" {
		line.WriteByte(' ')
		line.WriteString(rest)
	}
	return h.logger.Output(0, line.String())
}

func (h *stdLogHandler) with(op handlerOp) *stdLogHandler {
	ops := make([]handlerOp, len(h.ops), len(h.ops)+1)
	copy(ops, h.ops)
	return &stdLogHandler{original: h.original, logger: h.logger, location: h.location, ops: append(ops, op)}
}

func (h *stdLogHandler) WithAttrs(attrs []slog.Attr) slog.Handler {
	if len(attrs) == 0 {
		return h
	}
	return h.with(handlerOp{attrs: attrs})
}

func (h *stdLogHandler) WithGroup(name string) slog.Handler {
	if name == "" {
		return h
	}
	return h.with(handlerOp{group: name})
}
