package logdropllm

import (
	"context"
	"sync"

	"github.com/initialcodess/LogDrop-Go-Agent/internal/llmctx"
	"github.com/initialcodess/LogDrop-Go-Agent/internal/llmtext"
	"github.com/initialcodess/LogDrop-Go-Agent/logdrop"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
)

// Call is one call to a model that the application describes itself. Every method is safe when tracing does not run, on
// a nil Call and from several goroutines.
type Call struct {
	step          *Step
	mu            sync.Mutex
	counted       bool // the application gave token counts
	input, output llmtext.Value
	// What a model call that this package recognised inside told; the application's own values come first.
	learned []attribute.KeyValue
	text    *llmtext.Call
}

// StartCall starts a call to a model that this package does not recognise by itself, because of its address, its format
// or its client. Pass the returned context on to the request. A model call inside that is recognised is not recorded a
// second time. Nothing is recorded when provider or model is blank, not printable or longer than 128 characters.
//
//	ctx, call := logdropllm.StartCall(ctx, "my-company", "my-model")
//	defer call.End()
//	answer, err := ask(ctx, question)
//	call.RecordError(err).Tokens(answer.In, answer.Out)
func StartCall(ctx context.Context, provider, model string) (context.Context, *Call) {
	if ctx == nil {
		ctx = context.Background()
	}
	if !llmctx.Valid(provider) || !llmctx.Valid(model) || llmctx.CallOf(ctx) != nil {
		return ctx, &Call{step: &Step{span: trace.SpanFromContext(context.Background())}}
	}
	inner, span := otel.Tracer(scopeName, trace.WithInstrumentationVersion(logdrop.Version)).Start(ctx, "chat "+model,
		trace.WithSpanKind(trace.SpanKindClient), trace.WithAttributes(llmctx.OperationKey.String("chat"),
			attribute.String("gen_ai.provider.name", provider), attribute.String("gen_ai.request.model", model)))
	llmctx.Describe(ctx, span, "")
	call := &Call{step: &Step{span: span}}
	if span.IsRecording() {
		inner = llmctx.WithCall(inner, call)
	}
	return inner, call
}

// Open reports that the call has not ended.
func (c *Call) Open() bool {
	c.step.mu.Lock()
	defer c.step.mu.Unlock()
	return !c.step.ended
}

// Tokens gives the token counts: the input with its cached tokens, the output with its reasoning. A negative count is
// ignored.
func (c *Call) Tokens(input, output int64) *Call {
	return c.count("gen_ai.usage.input_tokens", input).count("gen_ai.usage.output_tokens", output)
}

// CachedTokens gives how many of the input tokens came from the provider's cache. A negative count is ignored.
func (c *Call) CachedTokens(count int64) *Call {
	return c.count("gen_ai.usage.cache_read.input_tokens", count)
}

func (c *Call) count(key string, count int64) *Call {
	if c != nil && count >= 0 {
		c.mu.Lock()
		defer c.mu.Unlock()
		c.counted = true
		c.step.span.SetAttributes(attribute.Int64(key, count))
	}
	return c
}

// ResponseModel gives the model that answered, when it is not the one that was asked for.
func (c *Call) ResponseModel(model string) *Call {
	if c != nil && llmctx.Valid(model) {
		c.step.span.SetAttributes(attribute.String("gen_ai.response.model", model))
	}
	return c
}

// Input gives what was asked: one text, or messages whose JSON is like [{"role": "user", "content": "..."}]. It leaves
// the process under the same conditions as the arguments of a tool, see Step.Arguments.
func (c *Call) Input(messages any) *Call {
	if c != nil {
		c.keep(&c.input, messages)
	}
	return c
}

// Output gives the text of the answer, under the same conditions as Input.
func (c *Call) Output(text string) *Call {
	if c != nil {
		c.keep(&c.output, text)
	}
	return c
}

func (c *Call) keep(into *llmtext.Value, value any) {
	if value == nil || !c.step.span.IsRecording() || llmtext.Current() == nil {
		return
	}
	copied := llmtext.MessagesOf(value)
	c.mu.Lock()
	defer c.mu.Unlock()
	*into = copied
}

// RecordError marks the call as failed and records the error's type, never its message. A nil error is ignored.
func (c *Call) RecordError(err error) *Call {
	if c != nil {
		c.step.RecordError(err)
	}
	return c
}

// learn takes what a recognised model call inside this one told.
func (c *Call) learn(found []attribute.KeyValue, text *llmtext.Call) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if len(found) > 0 {
		c.learned = found
	}
	if text != nil {
		c.text = text
	}
}

// End ends the call. Calling it again does nothing.
func (c *Call) End() {
	if c == nil || !c.step.finish() {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	span := c.step.span
	defer span.End()
	if !span.IsRecording() {
		return
	}
	for _, kv := range c.learned {
		if _, has := llmctx.Attribute(span, kv.Key); !has && (!c.counted || kv.Value.Type() != attribute.INT64) {
			span.SetAttributes(kv)
		}
	}
	if !llmtext.Current().Messages(span.SpanContext(), c.input, c.output) && c.text != nil {
		c.text.End(span.SpanContext())
	}
}
