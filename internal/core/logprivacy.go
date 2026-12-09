package core

import (
	"regexp"
	"strings"
	"unicode/utf8"
)

// Backend log privacy rules (conformance/logs/log-privacy.json, shared with the other agents and the collector's
// logdrop_log_privacy processor). The patterns are RE2 as written there; (?i) stands for ignoreCase and ${1} for $1.

// Log record limits (conformance/logs/log-export.json).
const (
	LogBodyBytes             = 8192
	LogStacktraceBytes       = 16384
	LogExceptionMessageBytes = 1024
	LogAttributeValueBytes   = 1024
	LogAttributesPerRecord   = 32
	LogRecordsPerSecond      = 200
	LogMinSeverity           = 13
	TruncationSuffix         = "…(truncated)"
)

type logRule struct {
	pattern     *regexp.Regexp
	replacement string
}

var (
	logRules = []logRule{
		{regexp.MustCompile(`\beyJ[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+`), "<jwt>"},
		{regexp.MustCompile(`(?i)\b(bearer|basic)[ \t]+[A-Za-z0-9_.+/=-]{8,}`), "${1} <secret>"},
		{regexp.MustCompile(`(?i)((?:password|passwd|secret|token|api[_-]?key|authorization)["']?[ \t]*[:=][ \t]*["']?)[^\s,"'}&]+`), "${1}<secret>"},
		{regexp.MustCompile(`[A-Za-z0-9_.+-]+@[A-Za-z0-9_-]+(?:\.[A-Za-z0-9_-]+)+`), "<email>"},
		{regexp.MustCompile(`\b[0-9]{1,3}(?:\.[0-9]{1,3}){3}(?::[0-9]+)?\b`), "<ip>"},
		{regexp.MustCompile(`\b[0-9](?:[ -]?[0-9]){12,18}\b`), "<card>"},
		{regexp.MustCompile(`(?:\+90|\b90|\b0)[ ]?5[0-9]{2}[ ]?[0-9]{3}[ ]?[0-9]{2}[ ]?[0-9]{2}\b|\b5[0-9]{2} [0-9]{3} [0-9]{2} [0-9]{2}\b`), "<phone>"},
	}
	secretAttributeKey = regexp.MustCompile(`(?i)password|passwd|secret|token|api[_-]?key|authorization|cookie|credential`)
)

// MaskLog applies the privacy rules in order, each replacing every match.
func MaskLog(text string) string {
	if text == "" {
		return text
	}
	for _, rule := range logRules {
		text = rule.pattern.ReplaceAllString(text, rule.replacement)
	}
	return text
}

// TruncateUTF8 keeps text when it fits in maxBytes; otherwise the longest prefix of whole characters that fits with
// TruncationSuffix, then the suffix (the result never exceeds maxBytes).
func TruncateUTF8(text string, maxBytes int) string {
	if len(text) <= maxBytes {
		return text
	}
	keep := maxBytes - len(TruncationSuffix)
	if keep < 0 {
		keep = 0
	}
	for keep > 0 && !utf8.RuneStart(text[keep]) {
		keep--
	}
	return text[:keep] + TruncationSuffix
}

// valid replaces invalid UTF-8, which OTLP strings must not carry.
func valid(text string) string { return strings.ToValidUTF8(text, "\uFFFD") }

// IsSecretLogAttributeKey reports a key whose value is replaced by <secret> whatever it is.
func IsSecretLogAttributeKey(key string) bool { return secretAttributeKey.MatchString(key) }

// MaskLogAttribute returns a log attribute's value as exported: a string under a secret key becomes <secret>, other
// strings are masked and truncated, other values are kept.
func MaskLogAttribute(key string, value any) any {
	text, ok := value.(string)
	if !ok {
		return value
	}
	if IsSecretLogAttributeKey(key) {
		return "<secret>"
	}
	return TruncateUTF8(MaskLog(text), LogAttributeValueBytes)
}

// LogRecord is one backend log record after the level filter, masked and truncated, ready to export.
type LogRecord struct {
	TimeUnixNano        int64
	ObservedUnixNano    int64
	SeverityNumber      int
	SeverityText        string
	Body                string
	Scope               string
	TraceID             [16]byte
	SpanID              [8]byte
	TraceFlags          byte
	HasSpan             bool
	ExceptionType       string
	ExceptionMessage    string
	ExceptionStacktrace string
	HasException        bool
	DroppedRecords      int64
	Attributes          []SafeAttribute
	DroppedAttributes   int
}

// RawLogAttribute is an attribute of a log record before masking.
type RawLogAttribute struct {
	Key   string
	Value any
}

// RawLogRecord is what a logging bridge hands over: unmasked, after the level filter.
type RawLogRecord struct {
	TimeUnixNano        int64
	SeverityNumber      int
	SeverityText        string
	Body                string
	Scope               string
	TraceID             [16]byte
	SpanID              [8]byte
	TraceFlags          byte
	HasSpan             bool
	ExceptionType       string
	ExceptionMessage    string
	ExceptionStacktrace string
	HasException        bool
	// Attributes are the record's own, in order; only the first LogAttributesPerRecord are kept.
	Attributes []RawLogAttribute
	// MoreAttributes counts the record's own attributes after those.
	MoreAttributes int
}

// PrepareLog masks and truncates raw. The attribute limit is applied by FinishLog, once the agent's own attributes
// are known.
func PrepareLog(raw *RawLogRecord, observedUnixNano int64) LogRecord {
	record := LogRecord{
		TimeUnixNano:     raw.TimeUnixNano,
		ObservedUnixNano: observedUnixNano,
		SeverityNumber:   raw.SeverityNumber,
		SeverityText:     valid(raw.SeverityText),
		Body:             TruncateUTF8(MaskLog(valid(raw.Body)), LogBodyBytes),
		Scope:            TruncateUTF8(valid(raw.Scope), LogAttributeValueBytes),
		HasSpan:          raw.HasSpan,
		HasException:     raw.HasException,
	}
	if raw.HasSpan {
		record.TraceID, record.SpanID, record.TraceFlags = raw.TraceID, raw.SpanID, raw.TraceFlags
	}
	if raw.HasException {
		record.ExceptionType = TruncateUTF8(valid(raw.ExceptionType), LogAttributeValueBytes)
		record.ExceptionMessage = TruncateUTF8(MaskLog(valid(raw.ExceptionMessage)), LogExceptionMessageBytes)
		record.ExceptionStacktrace = TruncateUTF8(MaskLog(valid(raw.ExceptionStacktrace)), LogStacktraceBytes)
	}
	own := raw.Attributes
	if len(own) > LogAttributesPerRecord {
		own = own[:LogAttributesPerRecord]
	}
	record.DroppedAttributes = raw.MoreAttributes + len(raw.Attributes) - len(own)
	record.Attributes = make([]SafeAttribute, 0, len(own))
	for _, a := range own {
		key := valid(a.Key)
		value := a.Value
		if text, ok := value.(string); ok {
			value = valid(text)
		}
		record.Attributes = append(record.Attributes, SafeAttribute{Key: key, Value: MaskLogAttribute(key, value)})
	}
	return record
}

// LogAttributes returns the attributes to export: the agent's own first (exception.*, logdrop.dropped_records), then
// the record's in order, at most LogAttributesPerRecord, and how many were left out.
func (r *LogRecord) LogAttributes() ([]SafeAttribute, int) {
	attributes := make([]SafeAttribute, 0, 4+len(r.Attributes))
	if r.HasException {
		if r.ExceptionType != "" {
			attributes = append(attributes, SafeAttribute{Key: "exception.type", Value: r.ExceptionType})
		}
		if r.ExceptionMessage != "" {
			attributes = append(attributes, SafeAttribute{Key: "exception.message", Value: r.ExceptionMessage})
		}
		if r.ExceptionStacktrace != "" {
			attributes = append(attributes, SafeAttribute{Key: "exception.stacktrace", Value: r.ExceptionStacktrace})
		}
	}
	if r.DroppedRecords > 0 {
		attributes = append(attributes, SafeAttribute{Key: "logdrop.dropped_records", Value: r.DroppedRecords})
	}
	dropped := r.DroppedAttributes
	for _, a := range r.Attributes {
		if len(attributes) == LogAttributesPerRecord {
			dropped++
			continue
		}
		attributes = append(attributes, a)
	}
	return attributes, dropped
}
