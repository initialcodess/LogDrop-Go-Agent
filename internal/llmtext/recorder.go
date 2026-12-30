package llmtext

import (
	"bytes"
	"encoding/json"
	"fmt"
	"sync/atomic"
	"time"

	"github.com/initialcodess/LogDrop-Go-Agent/internal/core"
	"github.com/initialcodess/LogDrop-Go-Agent/internal/export"
	"go.opentelemetry.io/otel/trace"
)

const (
	scope = "logdrop-llm-content"
	// MaxBody is the most that is read of one request, answer or stream event; what is larger is left out.
	MaxBody = 8 << 20
	// maxValue is the most that is kept of a tool's arguments or result until it is cut to its limit.
	maxValue = 1 << 20
	// QueueRecords and QueueBytes bound the texts that wait to be masked and sent.
	QueueRecords = 256
	QueueBytes   = 32 << 20
)

// Recorder hands the text of finished spans to the sender. A nil Recorder records nothing.
type Recorder struct{ pipeline *export.LogPipeline }

// NewRecorder sends through pipeline.
func NewRecorder(pipeline *export.LogPipeline) *Recorder { return &Recorder{pipeline} }

var current atomic.Pointer[Recorder]

// Use makes r the recorder of this process; nil turns text off.
func Use(r *Recorder) { current.Store(r) }

// Current returns the recorder, or nil while text is off, LogDrop refuses it (HTTP 403, 429) or tracing is stopped: then
// nothing of a request or an answer is looked at.
func Current() *Recorder {
	r := current.Load()
	if r == nil || r.pipeline.Paused() {
		return nil
	}
	return r
}

func (r *Recorder) record(span trace.SpanContext, size int, build func() []core.SafeAttribute) {
	if r == nil || !span.IsValid() || r.pipeline.Paused() {
		return
	}
	r.pipeline.AddPrepared(core.LogRecord{TimeUnixNano: time.Now().UnixNano(), SeverityNumber: 9, SeverityText: "INFO",
		Scope: scope, HasSpan: true, TraceID: span.TraceID(), SpanID: span.SpanID(), TraceFlags: byte(span.TraceFlags()),
		Size: size, Build: build})
}

// Call collects the text of one LLM call. Its methods are not safe for concurrent use.
type Call struct {
	recorder  *Recorder
	operation string
	request   []byte
	events    bool
	body      []byte // a whole answer, or the event being read
	line      []byte // of a stream
	skipping  bool   // the rest of a line or answer over MaxBody
	answer    answer
	shortened bool
}

// Start begins a call; request is its JSON body, or nil when it could not be copied or is larger than MaxBody.
func (r *Recorder) Start(operation string, request []byte) *Call {
	return &Call{recorder: r, operation: operation, request: request, shortened: request == nil}
}

// Events says that the answer is a stream of server-sent events.
func (c *Call) Events() { c.events = true }

// Read takes the bytes of the answer as they pass by.
func (c *Call) Read(p []byte) {
	if c.operation == "embeddings" { // numbers, no text
		return
	}
	if !c.events {
		if len(c.body)+len(p) > MaxBody {
			c.skipping, c.shortened, c.body = true, true, nil
		}
		if !c.skipping {
			c.body = append(c.body, p...)
		}
		return
	}
	for len(p) > 0 {
		end := bytes.IndexByte(p, '\n')
		piece := p
		if end >= 0 {
			piece = p[:end]
		}
		if len(c.line)+len(piece) > MaxBody {
			c.skipping, c.shortened, c.line = true, true, nil
		}
		if !c.skipping {
			c.line = append(c.line, piece...)
		}
		if end < 0 {
			return
		}
		p = p[end+1:]
		c.endLine()
	}
}

func (c *Call) endLine() {
	line := bytes.TrimSuffix(c.line, []byte{'\r'})
	if data, ok := bytes.CutPrefix(line, []byte("data:")); ok && len(c.body)+len(data) <= MaxBody {
		c.body = append(append(c.body, data...), '\n')
	} else if len(line) == 0 && !c.skipping {
		c.endEvent()
	}
	c.line, c.skipping = c.line[:0], false
}

func (c *Call) endEvent() {
	if len(bytes.TrimSpace(c.body)) > 0 {
		if event, err := decode(c.body); err == nil {
			for _, item := range list(event) {
				c.answer.observe(item)
			}
		}
	}
	c.body = c.body[:0]
}

// End queues the text of the call for the span.
func (c *Call) End(span trace.SpanContext) {
	if c.events {
		c.endLine()
		c.endEvent()
	}
	raw, operation, shortened := c.request, c.operation, c.shortened
	body, streamed, events := c.body, &c.answer, c.events
	c.recorder.record(span, len(raw)+len(body)+streamed.size, func() []core.SafeAttribute {
		var content []member
		if parsed, err := decode(raw); err == nil {
			content = request(operation, parsed)
		}
		if !events {
			if parsed, err := decode(body); err == nil {
				for _, item := range list(parsed) {
					streamed.observe(item)
				}
			}
		}
		return attributes(append(content, member{Output, streamed.read()}), shortened)
	})
}

// Value is a tool's arguments or result: a text or JSON.
type Value struct {
	text string
	json bool
	set  bool
}

// ValueOf copies v now, because the application may change it later: a string or bytes as they are (JSON when they are
// an object or an array), an error as its message, any other value as its JSON.
func ValueOf(v any) Value { return valueOf(v, maxValue) }

// MessagesOf copies the messages or the text of a call, of which the newest end counts, like ValueOf.
func MessagesOf(v any) Value { return valueOf(v, MaxBody) }

func valueOf(v any, limit int) (value Value) {
	defer func() {
		if recover() != nil { // a MarshalJSON or Error method of the application
			value = Value{}
		}
	}()
	var raw []byte
	switch given := v.(type) {
	case nil:
		return Value{}
	case string:
		return textValue(given, limit)
	case []byte:
		return textValue(string(given), limit)
	case error:
		return textValue(given.Error(), limit)
	default:
		var out bytes.Buffer
		e := json.NewEncoder(&out)
		e.SetEscapeHTML(false)
		if e.Encode(v) != nil {
			return textValue(fmt.Sprintf("%T", v), limit)
		}
		raw = bytes.TrimSpace(out.Bytes())
	}
	if len(raw) > limit {
		return Value{text: string(raw[:limit]), set: true}
	}
	return Value{text: string(raw), json: true, set: true}
}

func textValue(s string, limit int) Value {
	if len(s) > limit {
		return Value{text: s[:limit], set: true}
	}
	trimmed := bytes.TrimSpace([]byte(s))
	isJSON := len(trimmed) > 0 && (trimmed[0] == '{' || trimmed[0] == '[') && json.Valid(trimmed)
	return Value{text: s, json: isJSON, set: true}
}

func (v Value) content() any {
	if !v.set {
		return nil
	}
	if v.json {
		if parsed, err := decode([]byte(v.text)); err == nil {
			return parsed
		}
	}
	return v.text
}

// Step queues the arguments and the result of a tool or an agent for its span.
func (r *Recorder) Step(span trace.SpanContext, arguments, result Value) {
	if !arguments.set && !result.set {
		return
	}
	r.record(span, len(arguments.text)+len(result.text), func() []core.SafeAttribute {
		return attributes([]member{{Arguments, arguments.content()}, {Result, result.content()}}, false)
	})
}

// Messages queues the input and the output of a call that the application describes itself; false when it gave neither.
func (r *Recorder) Messages(span trace.SpanContext, input, output Value) bool {
	if !input.set && !output.set {
		return false
	}
	r.record(span, len(input.text)+len(output.text), func() []core.SafeAttribute {
		return attributes([]member{{Input, asked(input)}, {Output, answered(output)}}, false)
	})
	return true
}

// asked reads one text, or messages in the form of a provider.
func asked(input Value) []any {
	if !input.set {
		return nil
	}
	given := input.content()
	if _, plain := given.(string); !plain {
		for _, m := range request("chat", object{{"messages", given}}) {
			if messages, _ := m.value.([]any); m.key == Input && len(messages) > 0 {
				return messages
			}
		}
	}
	return message("user", parts(given))
}

func answered(output Value) []any {
	if output.text == "" {
		return nil
	}
	return message("assistant", []any{text(output.text, "text")})
}
