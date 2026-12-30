// Package llmctx carries the conversation, its user and the agent the current code works for in a context.Context, and
// names them on the spans of LLM calls, tools and agents.
package llmctx

import (
	"context"
	"strings"
	"unicode"
	"unicode/utf8"

	"go.opentelemetry.io/otel/attribute"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/trace"
)

// Span attributes (LogDrop-Backend-Spring docs/architecture/llm-monitoring.md).
const (
	OperationKey    = attribute.Key("gen_ai.operation.name")
	ConversationKey = attribute.Key("gen_ai.conversation.id")
	UserKey         = attribute.Key("logdrop.llm.user_id")
	AgentKey        = attribute.Key("gen_ai.agent.name")
	ToolKey         = attribute.Key("gen_ai.tool.name")
)

const maxLength = 128

// Valid reports an id or a name that may be sent: 1 to 128 printable characters.
func Valid(value string) bool {
	if strings.TrimSpace(value) == "" || !utf8.ValidString(value) || utf8.RuneCountInString(value) > maxLength {
		return false
	}
	return strings.IndexFunc(value, func(r rune) bool { return !unicode.IsPrint(r) }) < 0
}

// With returns ctx with value under key, or ctx itself when the value is not valid.
func With(ctx context.Context, key attribute.Key, value string) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	if !Valid(value) {
		return ctx
	}
	return context.WithValue(ctx, key, value)
}

// OpenCall is a model call that the application describes itself.
type OpenCall interface{ Open() bool }

type callKey struct{}

// WithCall returns ctx for the work inside call; nil says that the work is no part of the call around it.
func WithCall(ctx context.Context, call OpenCall) context.Context {
	return context.WithValue(ctx, callKey{}, call)
}

// CallOf returns the open call that the application describes itself around ctx, or nil.
func CallOf(ctx context.Context) OpenCall {
	if call, _ := ctx.Value(callKey{}).(OpenCall); call != nil && call.Open() {
		return call
	}
	return nil
}

// CallOperation reports an operation that is a call to a model.
func CallOperation(operation string) bool {
	switch operation {
	case "chat", "generate_content", "text_completion", "embeddings":
		return true
	}
	return false
}

func from(ctx context.Context, key attribute.Key) string {
	value, _ := ctx.Value(key).(string)
	return value
}

// Attribute returns a string attribute of a span that is open in this process.
func Attribute(span trace.Span, key attribute.Key) (string, bool) {
	open, ok := span.(sdktrace.ReadOnlySpan)
	if !ok || !span.IsRecording() {
		return "", false
	}
	for _, kv := range open.Attributes() {
		if kv.Key == key {
			return kv.Value.AsString(), true
		}
	}
	return "", false
}

// Describe names the conversation, its user and the agent on span, which started with ctx as its parent's context. The
// names the application gave come first, then the span's own (conversation is one that the request itself names), then
// those of the span around it.
func Describe(ctx context.Context, span trace.Span, conversation string) {
	if ctx == nil || !span.IsRecording() {
		return
	}
	parent := trace.SpanFromContext(ctx)
	if id := from(ctx, ConversationKey); id != "" {
		span.SetAttributes(ConversationKey.String(id))
	} else if _, has := Attribute(span, ConversationKey); !has {
		if !Valid(conversation) {
			conversation, _ = Attribute(parent, ConversationKey)
		}
		if Valid(conversation) {
			span.SetAttributes(ConversationKey.String(conversation))
		}
	}
	if id := from(ctx, UserKey); id != "" {
		span.SetAttributes(UserKey.String(id))
	}
	if _, has := Attribute(span, AgentKey); !has {
		name, _ := Attribute(parent, AgentKey) // the nearest agent, also one that a framework runs
		if !Valid(name) {
			name = from(ctx, AgentKey)
		}
		if name != "" {
			span.SetAttributes(AgentKey.String(name))
		}
	}
}
