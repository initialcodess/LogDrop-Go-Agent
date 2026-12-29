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
	// may is a cheap necessary condition: when it is false for a text the pattern cannot match there, so the rule is
	// skipped. It only ever has to say true too often, never too rarely.
	may func(string) bool
	// segment marks a rule whose matches consist only of emailChar bytes (and that has no anchors): it is applied to
	// the maximal runs of those bytes around each '@' instead of the whole text.
	segment bool
}

var (
	logRules = []logRule{
		{regexp.MustCompile(`\beyJ[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+`), "<jwt>",
			func(s string) bool { return strings.Contains(s, "eyJ") }, false},
		{regexp.MustCompile(`(?i)\b(bearer|basic)[ \t]+[A-Za-z0-9_.+/=-]{8,}`), "${1} <secret>",
			func(s string) bool { return hasFoldedKeyword(s, schemeKeywords) }, false},
		{regexp.MustCompile(`(?i)((?:password|passwd|secret|token|api[_-]?key|authorization)["']?[ \t]*[:=][ \t]*["']?)[^\s,"'}&]+`), "${1}<secret>",
			func(s string) bool { return strings.ContainsAny(s, ":=") && hasFoldedKeyword(s, secretKeywords) }, false},
		{regexp.MustCompile(`[A-Za-z0-9_.+-]+@[A-Za-z0-9_-]+(?:\.[A-Za-z0-9_-]+)+`), "<email>",
			func(s string) bool { return strings.IndexByte(s, '@') >= 0 }, true},
		{regexp.MustCompile(`\b[0-9]{1,3}(?:\.[0-9]{1,3}){3}(?::[0-9]+)?\b`), "<ip>", hasDottedQuad, false},
		{regexp.MustCompile(`\b[0-9](?:[ -]?[0-9]){12,18}\b`), "<card>",
			func(s string) bool { return longestDigitRun(s) >= 13 }, false},
		{regexp.MustCompile(`(?:\+90|\b90|\b0)[ ]?5[0-9]{2}[ ]?[0-9]{3}[ ]?[0-9]{2}[ ]?[0-9]{2}\b|\b5[0-9]{2} [0-9]{3} [0-9]{2} [0-9]{2}\b`), "<phone>",
			func(s string) bool { return longestDigitRun(s) >= 10 }, false},
	}
	secretAttributeKey = regexp.MustCompile(`(?i)password|passwd|secret|token|api[_-]?key|authorization|cookie|credential`)

	// Lower-case ASCII words one of which must occur (any case) for the rule to match: "passw" stands for password and
	// passwd, "key" for api[_-]?key.
	schemeKeywords = []string{"bearer", "basic"}
	secretKeywords = []string{"passw", "secret", "token", "authorization", "key"}
)

// MaskLog applies the privacy rules in order, each replacing every match. The result is exactly that of running every
// pattern over the whole text; to get there faster a rule is skipped when its trigger is missing, and rules run line
// by line (no pattern matches across a newline, and a line start or end is a word boundary like the text's own) only
// on the lines whose trigger is present.
func MaskLog(text string) string {
	if text == "" {
		return text
	}
	for i := range logRules {
		text = logRules[i].apply(text)
	}
	return text
}

func (r *logRule) apply(text string) string {
	if !r.may(text) {
		return text
	}
	if r.segment {
		return r.applySegments(text)
	}
	if strings.IndexByte(text, '\n') < 0 {
		return r.pattern.ReplaceAllString(text, r.replacement)
	}
	var out strings.Builder
	last := 0
	for start := 0; start < len(text); {
		end := strings.IndexByte(text[start:], '\n')
		if end < 0 {
			end = len(text)
		} else {
			end += start
		}
		if line := text[start:end]; r.may(line) {
			if masked := r.pattern.ReplaceAllString(line, r.replacement); masked != line {
				if out.Len() == 0 {
					out.Grow(len(text))
				}
				out.WriteString(text[last:start])
				out.WriteString(masked)
				last = end
			}
		}
		start = end + 1
	}
	if last == 0 {
		return text
	}
	out.WriteString(text[last:])
	return out.String()
}

// applySegments applies the rule to each maximal run of emailChar bytes that holds an '@'; a match never extends past
// such a run and the pattern has no anchors, so the result equals the whole-text replacement.
func (r *logRule) applySegments(text string) string {
	var out strings.Builder
	last := 0
	for i := 0; i < len(text); {
		at := strings.IndexByte(text[i:], '@')
		if at < 0 {
			break
		}
		at += i
		start, end := at, at+1
		for start > 0 && emailChar(text[start-1]) {
			start--
		}
		for end < len(text) && emailChar(text[end]) {
			end++
		}
		segment := text[start:end]
		if masked := r.pattern.ReplaceAllString(segment, r.replacement); masked != segment {
			if out.Len() == 0 {
				out.Grow(len(text))
			}
			out.WriteString(text[last:start])
			out.WriteString(masked)
			last = end
		}
		i = end
	}
	if last == 0 {
		return text
	}
	out.WriteString(text[last:])
	return out.String()
}

func emailChar(c byte) bool {
	return c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9' || c == '_' || c == '.' || c == '+' ||
		c == '-' || c == '@'
}

func isDigit(c byte) bool { return c >= '0' && c <= '9' }

// hasFoldedKeyword reports one of the lower-case ASCII keywords in s in any ASCII case. Go's (?i) also folds the
// Kelvin sign to k and the long s to s, so a text holding either always counts as a hit.
func hasFoldedKeyword(s string, keywords []string) bool {
	for i := 0; i < len(s); i++ {
		c := s[i] | 0x20
		for _, k := range keywords {
			if k[0] != c || len(s)-i < len(k) {
				continue
			}
			match := true
			for j := 1; j < len(k); j++ {
				if s[i+j]|0x20 != k[j] {
					match = false
					break
				}
			}
			if match {
				return true
			}
		}
	}
	return strings.Contains(s, "\u212A") || strings.Contains(s, "\u017F")
}

// hasDottedQuad reports four digit groups joined by single dots (what an IPv4 address needs at least).
func hasDottedQuad(s string) bool {
	for i := 0; i < len(s); {
		if !isDigit(s[i]) {
			i++
			continue
		}
		groups := 1
		for i < len(s) && isDigit(s[i]) {
			i++
		}
		for i+1 < len(s) && s[i] == '.' && isDigit(s[i+1]) {
			i++
			for i < len(s) && isDigit(s[i]) {
				i++
			}
			groups++
		}
		if groups >= 4 {
			return true
		}
	}
	return false
}

// longestDigitRun counts the digits of the longest run of digits joined by at most one space or hyphen each (a card
// needs 13, a phone number 10).
func longestDigitRun(s string) int {
	longest, run := 0, 0
	for i := 0; i < len(s); i++ {
		switch c := s[i]; {
		case isDigit(c):
			run++
			longest = max(longest, run)
		case (c == ' ' || c == '-') && run > 0 && i+1 < len(s) && isDigit(s[i+1]):
		default:
			run = 0
		}
	}
	return longest
}

// MaskText masks text and truncates it to limit bytes.
func MaskText(text string, limit int) string { return maskTruncate(text, limit) }

// maskTruncate masks text and truncates it to limit bytes. A text far over the limit is cut first at the first
// newline at least 1 KB past the limit: masking is line-local, so the masked cut is a prefix of the masked whole and,
// once it is longer than the limit, truncates to the same bytes. Otherwise (one long line, or masking shrank the cut
// to the limit) the whole text is masked.
func maskTruncate(text string, limit int) string {
	if from := limit + 1024; len(text) > from {
		if newline := strings.IndexByte(text[from:], '\n'); newline >= 0 {
			if masked := MaskLog(valid(text[:from+newline])); len(masked) > limit {
				return TruncateUTF8(masked, limit)
			}
		}
	}
	return TruncateUTF8(MaskLog(valid(text)), limit)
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
	return maskTruncate(text, LogAttributeValueBytes)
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
	// Build, when set, gives the attributes, masked, on the sender's goroutine; without any the record is not sent. Size
	// is about how many bytes it holds until then.
	Build func() []SafeAttribute
	Size  int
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
		Body:             maskTruncate(raw.Body, LogBodyBytes),
		Scope:            TruncateUTF8(valid(raw.Scope), LogAttributeValueBytes),
		HasSpan:          raw.HasSpan,
		HasException:     raw.HasException,
	}
	if raw.HasSpan {
		record.TraceID, record.SpanID, record.TraceFlags = raw.TraceID, raw.SpanID, raw.TraceFlags
	}
	if raw.HasException {
		record.ExceptionType = TruncateUTF8(valid(raw.ExceptionType), LogAttributeValueBytes)
		record.ExceptionMessage = maskTruncate(raw.ExceptionMessage, LogExceptionMessageBytes)
		record.ExceptionStacktrace = maskTruncate(raw.ExceptionStacktrace, LogStacktraceBytes)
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
