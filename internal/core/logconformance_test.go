package core

import (
	"encoding/json"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
)

// The shared backend log cases in conformance/logs, copied from the Java agent (the reference; reference.py).

func loadLogs(t *testing.T, name string, into any) {
	t.Helper()
	raw, err := os.ReadFile(filepath.Join("..", "..", "conformance", "logs", name))
	if err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(raw, into); err != nil {
		t.Fatal(err)
	}
}

type logPrivacyJSON struct {
	Rules []struct {
		Name, Pattern, Replacement string
		IgnoreCase                 bool
	}
	SecretAttributeKey struct {
		Pattern    string
		IgnoreCase bool
	}
	Cases []struct {
		Name, Input, Expected string
	}
	AttributeCases []struct {
		Name, Key       string
		Value, Expected any
	}
}

type logExportJSON struct {
	Switch struct {
		Env     string
		Default bool
		On      []string
	}
	MinSeverityNumber int
	Limits            struct {
		BodyBytes, StacktraceBytes, ExceptionMessageBytes, AttributeValueBytes int
		AttributesPerRecord, RecordsPerSecondPerProcess                        int
		TruncationSuffix                                                       string
	}
	Truncation []struct {
		Name, Input, Repeat string
		Times, MaxBytes     int
		ExpectedBytes       int
		Truncated           bool
	}
	Severity []struct {
		Name           string
		SeverityNumber int
		Exported       bool
	}
}

// The Go rules are the shared ones, in the same order, with the same replacements.
func TestLogRulesMatchSharedFile(t *testing.T) {
	var file logPrivacyJSON
	loadLogs(t, "log-privacy.json", &file)
	if len(file.Rules) != len(logRules) {
		t.Fatalf("%d rules here, %d shared", len(logRules), len(file.Rules))
	}
	for i, r := range file.Rules {
		pattern := r.Pattern
		if r.IgnoreCase {
			pattern = "(?i)" + pattern
		}
		replacement := strings.ReplaceAll(r.Replacement, "$1", "${1}")
		if logRules[i].pattern.String() != pattern || logRules[i].replacement != replacement {
			t.Errorf("rule %s differs: %q %q", r.Name, logRules[i].pattern.String(), logRules[i].replacement)
		}
	}
	if !file.SecretAttributeKey.IgnoreCase || secretAttributeKey.String() != "(?i)"+file.SecretAttributeKey.Pattern {
		t.Errorf("secret attribute key differs: %q", secretAttributeKey.String())
	}
}

func TestLogPrivacyCases(t *testing.T) {
	var file logPrivacyJSON
	loadLogs(t, "log-privacy.json", &file)
	if len(file.Cases) == 0 || len(file.AttributeCases) == 0 {
		t.Fatal("no cases")
	}
	for _, c := range file.Cases {
		t.Run(c.Name, func(t *testing.T) {
			if got := MaskLog(c.Input); got != c.Expected {
				t.Fatalf("got %q, want %q", got, c.Expected)
			}
		})
	}
	for _, c := range file.AttributeCases {
		t.Run("attribute "+c.Name, func(t *testing.T) {
			value, expected := c.Value, c.Expected
			// JSON numbers arrive as float64; the agent's integers are int64.
			if f, ok := value.(float64); ok {
				value, expected = int64(f), int64(expected.(float64))
			}
			if got := MaskLogAttribute(c.Key, value); !reflect.DeepEqual(got, expected) {
				t.Fatalf("got %v, want %v", got, expected)
			}
		})
	}
}

func TestLogExportCases(t *testing.T) {
	var file logExportJSON
	loadLogs(t, "log-export.json", &file)
	if file.Switch.Env != "LOGDROP_LOGS_ENABLED" || file.Switch.Default || !reflect.DeepEqual(file.Switch.On, []string{"true"}) {
		t.Fatalf("switch %+v", file.Switch)
	}
	l := file.Limits
	if l.BodyBytes != LogBodyBytes || l.StacktraceBytes != LogStacktraceBytes || l.ExceptionMessageBytes != LogExceptionMessageBytes ||
		l.AttributeValueBytes != LogAttributeValueBytes || l.AttributesPerRecord != LogAttributesPerRecord ||
		l.RecordsPerSecondPerProcess != LogRecordsPerSecond || l.TruncationSuffix != TruncationSuffix ||
		file.MinSeverityNumber != LogMinSeverity {
		t.Fatalf("limits differ: %+v", l)
	}
	if len(file.Truncation) == 0 || len(file.Severity) == 0 {
		t.Fatal("no cases")
	}
	for _, c := range file.Truncation {
		t.Run(c.Name, func(t *testing.T) {
			text := c.Input
			if c.Repeat != "" {
				text = strings.Repeat(c.Repeat, c.Times)
			}
			got := TruncateUTF8(text, c.MaxBytes)
			if len(got) != c.ExpectedBytes || strings.HasSuffix(got, TruncationSuffix) != c.Truncated {
				t.Fatalf("%d bytes, truncated %v", len(got), strings.HasSuffix(got, TruncationSuffix))
			}
			if !strings.HasPrefix(text, strings.TrimSuffix(got, TruncationSuffix)) {
				t.Fatal("not a prefix")
			}
		})
	}
	for _, c := range file.Severity {
		t.Run(c.Name, func(t *testing.T) {
			if (c.SeverityNumber >= LogMinSeverity) != c.Exported {
				t.Fatal("severity filter")
			}
		})
	}
}

func TestPrepareLogLimits(t *testing.T) {
	raw := RawLogRecord{
		Body:                strings.Repeat("a", 9000) + " password=x",
		SeverityNumber:      17,
		Scope:               "orders",
		HasException:        true,
		ExceptionType:       "*fs.PathError",
		ExceptionMessage:    "open ali@x.io " + strings.Repeat("m", 2000),
		ExceptionStacktrace: "boom ali@x.io\n" + strings.Repeat("at x.Y.z(Y.java:1)\n", 2000),
		MoreAttributes:      3,
	}
	for i := range 40 {
		raw.Attributes = append(raw.Attributes, RawLogAttribute{Key: "k" + strings.Repeat("x", i), Value: "v"})
	}
	raw.Attributes[0] = RawLogAttribute{Key: "user.email", Value: "ali@x.io"}
	raw.Attributes[1] = RawLogAttribute{Key: "db.password", Value: "hunter2"}
	raw.Attributes[2] = RawLogAttribute{Key: "invalid", Value: "a\xffb"}
	record := PrepareLog(&raw, 1)
	if len(record.Body) != LogBodyBytes || !strings.HasSuffix(record.Body, TruncationSuffix) {
		t.Fatalf("body %d", len(record.Body))
	}
	if len(record.ExceptionStacktrace) != LogStacktraceBytes || !strings.HasPrefix(record.ExceptionStacktrace, "boom <email>\n") {
		t.Fatalf("stacktrace %d %q", len(record.ExceptionStacktrace), record.ExceptionStacktrace[:20])
	}
	if len(record.ExceptionMessage) != LogExceptionMessageBytes || !strings.HasPrefix(record.ExceptionMessage, "open <email> ") {
		t.Fatalf("message %d", len(record.ExceptionMessage))
	}
	record.DroppedRecords = 7
	attributes, dropped := record.LogAttributes()
	if len(attributes) != LogAttributesPerRecord {
		t.Fatalf("%d attributes", len(attributes))
	}
	// 4 agent attributes + 28 of the record's 40, then 12 + 3 more left out.
	if dropped != 40-28+3 {
		t.Fatalf("dropped %d", dropped)
	}
	want := []string{"exception.type", "exception.message", "exception.stacktrace", "logdrop.dropped_records", "user.email", "db.password", "invalid"}
	for i, key := range want {
		if attributes[i].Key != key {
			t.Fatalf("attribute %d is %s, want %s", i, attributes[i].Key, key)
		}
	}
	if attributes[3].Value != int64(7) || attributes[4].Value != "<email>" || attributes[5].Value != "<secret>" || attributes[6].Value != "a�b" {
		t.Fatalf("values %v", attributes[:7])
	}
}
