package logdropllm

import (
	"bytes"
	"strconv"
	"strings"

	"go.opentelemetry.io/otel/attribute"
)

const (
	maxDepth = 4   // response.usage.input_tokens_details.cached_tokens
	maxText  = 128 // a longer string is no name this package reads
)

// reader takes the model, the token counts and the failure from JSON, or from the data of server-sent events, as the
// bytes pass by. It keeps no other value: whatever the size of the text, it holds one key or value of at most maxText
// bytes.
type reader struct {
	events bool // the bytes are server-sent events

	model        string
	conversation string // OpenAI's own, named by a request
	counts       map[string]int64
	failure      string
	last         bool // this event is the last one of the stream
	done         bool // and it was read to its end

	line int // of a stream: how much of "data:" matched, or -1 in a line of another field

	// The JSON value.
	depth    int // open objects and arrays, without an array around the whole value
	ignore   int // the depth of an array whose content is skipped, or 0
	path     [maxDepth + 1]string
	key      bool // the next string is a key
	inString bool
	escaped  bool
	tooLong  bool
	text     []byte
}

func (r *reader) read(p []byte) {
	for i := 0; i < len(p); i++ {
		if r.inString && !r.escaped && (r.ignore > 0 || r.tooLong) && (!r.events || r.line == len(dataField)) {
			// Text and data that are not kept: on to the end of the string, an escape or, in a stream, the line.
			skip := bytes.IndexAny(p[i:], "\"\\\n")
			if skip < 0 {
				return
			}
			i += skip
		}
		if r.events {
			r.event(p[i])
		} else {
			r.json(p[i])
		}
	}
}

const dataField = "data:"

func (r *reader) event(b byte) {
	switch {
	case b == '\n':
		if r.line == 0 { // an empty line ends the event
			r.reset()
			r.done = r.done || r.last
		}
		r.line = 0
	case b == '\r':
	case r.line == len(dataField):
		r.json(b)
	case r.line >= 0 && dataField[r.line] == b:
		r.line++
	default:
		r.line = -1
	}
}

func (r *reader) reset() {
	r.depth, r.ignore, r.key, r.inString, r.escaped, r.tooLong, r.text = 0, 0, false, false, false, false, r.text[:0]
}

func (r *reader) json(b byte) {
	if r.inString {
		switch {
		case r.escaped:
			r.escaped = false
			if b == '/' || b == '"' || b == '\\' {
				r.keep(b)
			} else {
				r.tooLong = true // no name needs another escape
			}
		case b == '\\':
			r.escaped = true
		case b == '"':
			r.inString = false
			r.word(true)
		default:
			r.keep(b)
		}
		return
	}
	switch b {
	case '"':
		r.inString = true
	case '{', '[':
		if b == '[' && r.depth == 0 {
			return
		}
		r.depth++
		if r.ignore == 0 && (b == '[' || r.depth > maxDepth) {
			r.ignore = r.depth
		}
		r.key = b == '{'
	case '}', ']':
		r.word(false)
		if r.ignore == r.depth {
			r.ignore = 0
		}
		if r.depth > 0 {
			r.depth--
		}
		r.key = false
	case ',':
		r.word(false)
		r.key = true
	case ':', ' ', '\t', '\r', '\n':
		r.word(false)
	default:
		r.keep(b)
	}
}

func (r *reader) keep(b byte) {
	if r.ignore > 0 || r.tooLong {
		return
	}
	if len(r.text) == maxText {
		r.tooLong = true
		return
	}
	r.text = append(r.text, b)
}

// word ends a string, or a number, true, false or null.
func (r *reader) word(quoted bool) {
	text, usable := string(r.text), !r.tooLong
	r.text, r.tooLong = r.text[:0], false
	if r.ignore > 0 || (text == "" && !quoted && usable) {
		return
	}
	if r.depth == 0 {
		if text == "DONE" { // OpenAI's last event is "[DONE]"
			r.done = true
		}
		return
	}
	if quoted && r.key {
		r.key = false
		if !usable {
			text = ""
		}
		r.path[r.depth] = text
		return
	}
	if usable {
		r.value(r.path[1:r.depth+1], text, quoted)
	}
}

func (r *reader) value(path []string, text string, quoted bool) {
	if len(path) == 1 && path[0] == "type" && r.events {
		switch text {
		case "error":
			if r.failure == "" {
				r.failure = "_OTHER"
			}
			r.last = true
		case "message_stop", "response.completed", "response.incomplete", "response.failed":
			r.last = true
		}
		return
	}
	if len(path) > 1 && (path[0] == "response" || path[0] == "message") { // the events of OpenAI and Anthropic
		path = path[1:]
	}
	name := path[len(path)-1]
	if !r.events && quoted && path[0] == "conversation" && (len(path) == 1 || len(path) == 2 && name == "id") {
		r.conversation = text
		return
	}
	switch {
	case len(path) == 1:
		if quoted && text != "" && (name == "model" || name == "modelVersion") {
			r.model = text
		}
	case path[0] == "error":
		if len(path) == 2 && (name == "type" || name == "code") && text != "null" && (r.failure == "" || r.failure == "_OTHER") {
			r.failure = errorName(text)
		}
	case (path[0] == "usage" || path[0] == "usageMetadata") && !quoted:
		if len(path) == 3 && !strings.HasSuffix(path[1], "_details") {
			return
		}
		if n, err := strconv.ParseInt(text, 10, 64); err == nil && n >= 0 && countNames[name] {
			if r.counts == nil {
				r.counts = map[string]int64{}
			}
			r.counts[name] = n
		}
	}
}

// errorName passes a provider's error type or code ("overloaded_error"), and nothing that could be a sentence.
func errorName(text string) string {
	for _, c := range text {
		if (c < 'a' || c > 'z') && (c < 'A' || c > 'Z') && (c < '0' || c > '9') && !strings.ContainsRune("_-.", c) {
			return "_OTHER"
		}
	}
	if text == "" || len(text) > 64 {
		return "_OTHER"
	}
	return text
}

var countNames = map[string]bool{
	"prompt_tokens": true, "input_tokens": true, "completion_tokens": true, "output_tokens": true,
	"cached_tokens": true, "cache_write_tokens": true, "reasoning_tokens": true, "thinking_tokens": true,
	"cache_read_input_tokens": true, "cache_creation_input_tokens": true,
	"promptTokenCount": true, "toolUsePromptTokenCount": true, "candidatesTokenCount": true,
	"thoughtsTokenCount": true, "cachedContentTokenCount": true,
}

// usage gives the token counts the meaning of the semantic conventions: the input includes cached tokens and the output
// includes reasoning. Anthropic and Google report those parts separately.
func (r *reader) usage() []attribute.KeyValue {
	var out []attribute.KeyValue
	// add sets key to the sum of the parts that were reported.
	add := func(key string, names ...string) {
		sum, found := int64(0), false
		for _, name := range names {
			if n, ok := r.counts[name]; ok {
				sum, found = sum+n, true
			}
		}
		if found {
			out = append(out, attribute.Int64(key, sum))
		}
	}
	first := func(names ...string) string {
		for _, name := range names {
			if _, ok := r.counts[name]; ok {
				return name
			}
		}
		return ""
	}
	if first("promptTokenCount", "candidatesTokenCount") != "" {
		add("gen_ai.usage.input_tokens", "promptTokenCount", "toolUsePromptTokenCount")
		add("gen_ai.usage.output_tokens", "candidatesTokenCount", "thoughtsTokenCount")
	} else {
		if input := first("prompt_tokens", "input_tokens"); input != "" {
			add("gen_ai.usage.input_tokens", input, "cache_read_input_tokens", "cache_creation_input_tokens")
		}
		add("gen_ai.usage.output_tokens", first("completion_tokens", "output_tokens"))
	}
	add("gen_ai.usage.cache_read.input_tokens", first("cache_read_input_tokens", "cached_tokens", "cachedContentTokenCount"))
	add("gen_ai.usage.cache_creation.input_tokens", first("cache_creation_input_tokens", "cache_write_tokens"))
	add("gen_ai.usage.reasoning.output_tokens", first("reasoning_tokens", "thinking_tokens", "thoughtsTokenCount"))
	return out
}
