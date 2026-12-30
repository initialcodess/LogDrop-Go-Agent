// Package logdropllm traces calls to language models for LogDrop: give the client library the HTTP client of this
// package. It works with the official libraries of OpenAI, Anthropic and Google and with every service that speaks one
// of their protocols. Each call becomes a span with the provider, the model, the token counts, the duration and the
// failure.
//
//	openai.NewClient(option.WithHTTPClient(logdropllm.HTTPClient()))
//	anthropic.NewClient(option.WithHTTPClient(logdropllm.HTTPClient()))
//	genai.NewClient(ctx, &genai.ClientConfig{HTTPClient: logdropllm.HTTPClient()})
//
// WithConversation, WithUser, StartAgent and StartTool add what an HTTP request cannot tell: which conversation a call
// belongs to, for whom, and which agents and tools run. StartCall records a call to a model that is not recognised.
//
// Spans never hold prompts, answers or tool data. Only the model of a request and the model and usage of a response are
// kept, read while the application reads the response; requests and responses pass through unchanged. A streamed OpenAI
// chat completion tells its token counts only when the application asks for them (StreamOptions.IncludeUsage). With
// LOGDROP_LLM_CONTENT_ENABLED=true the text is also sent, masked, apart from the spans, for a project that has it on.
//
// A library that retries a failed request sends a new one, so each attempt has its own span; only the one that was
// answered has tokens. A library that makes a span for the call itself (Anthropic's, Google's ADK) keeps that one span
// for all attempts, and this package makes none.
package logdropllm

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"runtime"
	"strconv"
	"strings"
	"sync"

	"github.com/initialcodess/LogDrop-Go-Agent/internal/llmctx"
	"github.com/initialcodess/LogDrop-Go-Agent/internal/llmtext"
	"github.com/initialcodess/LogDrop-Go-Agent/logdrop"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/trace"
)

const scopeName = "logdrop-llm"

// HTTPClient returns a client whose model calls are traced; each call's HTTP request is a span below it.
func HTTPClient() *http.Client { return &http.Client{Transport: Transport(nil)} }

// Transport traces the model calls sent through base and passes every other request (files, batches, token counts) on
// as it is. A nil base is logdrop.Transport(nil). For a client with a transport of its own, use
// logdropllm.Transport(own), or logdropllm.Transport(logdrop.Transport(own)) to trace its HTTP requests as well.
func Transport(base http.RoundTripper) http.RoundTripper {
	if base == nil {
		base = logdrop.Transport(nil)
	}
	return transport{base}
}

type transport struct{ base http.RoundTripper }

// tracedKey marks the context of a request that already has its span, so that two transports count a call once.
type tracedKey struct{}

func (t transport) RoundTrip(r *http.Request) (*http.Response, error) {
	c, traced := start(r)
	if c == nil {
		return t.base.RoundTrip(r)
	}
	finished := false
	defer func() { // a panic of base stays the application's, but does not leave the span open
		if !finished {
			c.fail("panic")
		}
	}()
	response, err := t.base.RoundTrip(traced)
	finished = true
	switch {
	case err != nil:
		c.fail(errorType(err))
	case response == nil || response.Body == nil:
		c.end()
	case response.StatusCode >= 400:
		c.fail(strconv.Itoa(response.StatusCode))
	case !c.span.IsRecording():
		c.end()
	default:
		if response.Header.Get("Content-Encoding") == "" {
			c.reader = &reader{events: strings.HasPrefix(response.Header.Get("Content-Type"), "text/event-stream")}
			if c.text != nil && c.reader.events {
				c.text.Events()
			}
		}
		b := &body{response.Body, c}
		runtime.AddCleanup(b, func(c *call) { c.end() }, c) // a response that is dropped without Close
		response.Body = b
	}
	return response, err
}

// start returns the call of a request and the request to send, or nil when it is no model call.
func start(r *http.Request) (c *call, traced *http.Request) {
	defer func() {
		if recover() != nil {
			c = nil
		}
	}()
	if r == nil || r.URL == nil || r.Method != http.MethodPost || r.Context().Value(tracedKey{}) != nil {
		return nil, nil
	}
	e, ok := endpointOf(r.URL)
	if !ok {
		return nil, nil
	}
	ctx := r.Context()
	c = &call{span: trace.SpanFromContext(ctx)}
	if own, _ := llmctx.CallOf(ctx).(*Call); own != nil {
		c.own, c.span, c.foreign = own, own.step.span, true
	} else if c.foreign = tracesItself(c.span); !c.foreign {
		ctx, c.span = otel.Tracer(scopeName, trace.WithInstrumentationVersion(logdrop.Version)).Start(ctx, e.operation,
			trace.WithSpanKind(trace.SpanKindClient))
	}
	if c.span.IsRecording() {
		c.describe(r, e)
	}
	return c, r.WithContext(context.WithValue(ctx, tracedKey{}, true))
}

// tracesItself reports an open span that stands for this call already: the client library's, or the application's own
// with gen_ai.operation.name.
func tracesItself(span trace.Span) bool {
	operation, _ := llmctx.Attribute(span, llmctx.OperationKey)
	return llmctx.CallOperation(operation)
}

// describe sets what is known before the call. A call must not go unanswered because it could not be described.
func (c *call) describe(r *http.Request, e endpoint) {
	defer func() { _ = recover() }()
	in := c.readRequest(r, e)
	if e.model == "" {
		e.model = in.model
	}
	host, port := server(r.URL)
	known := []attribute.KeyValue{llmctx.OperationKey.String(e.operation), attribute.String("gen_ai.provider.name", e.provider)}
	if e.model != "" {
		known = append(known, attribute.String("gen_ai.request.model", e.model))
	}
	if host != "" && port > 0 {
		known = append(known, attribute.String("server.address", host), attribute.Int("server.port", port))
	}
	llmctx.Describe(r.Context(), c.span, in.conversation)
	if c.foreign {
		c.add(known)
		return
	}
	if e.model != "" {
		c.span.SetName(e.operation + " " + e.model)
	}
	c.span.SetAttributes(known...)
}

// add sets the attributes that the span does not have yet.
func (c *call) add(attributes []attribute.KeyValue) {
	for _, kv := range attributes {
		if _, has := llmctx.Attribute(c.span, kv.Key); !has {
			c.span.SetAttributes(kv)
		}
	}
}

func server(u *url.URL) (string, int) {
	port, _ := strconv.Atoi(u.Port())
	if port == 0 {
		port = map[string]int{"https": 443, "http": 80}[u.Scheme]
	}
	return u.Hostname(), port
}

// readRequest reads the names of a request from a copy of its body, which the client libraries provide for retries, and
// keeps the copy when text is on. Without a copy the body is left alone and the call has only the model of its response.
func (c *call) readRequest(r *http.Request, e endpoint) (in reader) {
	recorder := llmtext.Current()
	var raw []byte
	defer func() {
		if recorder != nil {
			c.text = recorder.Start(e.operation, raw)
		}
	}()
	if r.GetBody == nil || recorder == nil && e.model != "" {
		return in
	}
	copied, err := r.GetBody()
	if err != nil {
		return in
	}
	defer copied.Close()
	if recorder != nil {
		all, err := io.ReadAll(io.LimitReader(copied, llmtext.MaxBody+1))
		if err == nil && len(all) <= llmtext.MaxBody {
			raw = all
		}
		in.read(all)
		return in
	}
	// Only OpenAI's responses can name a conversation of their own; otherwise the model is all there is to find.
	responses := strings.HasSuffix(strings.TrimRight(r.URL.Path, "/"), "/responses")
	buffer := make([]byte, 16<<10)
	for in.model == "" || responses {
		n, err := copied.Read(buffer)
		in.read(buffer[:n])
		if err != nil {
			break
		}
	}
	return in
}

// errorType is a low-cardinality name of a failure, never its message.
func errorType(err error) string {
	var network net.Error
	switch {
	case errors.Is(err, context.Canceled):
		return "canceled"
	case errors.Is(err, context.DeadlineExceeded), errors.As(err, &network) && network.Timeout():
		return "timeout"
	case errors.Is(err, io.ErrUnexpectedEOF):
		return "unexpected_eof"
	}
	return fmt.Sprintf("%T", err)
}

// call is one request's span. It ends once: with a failure, the end of the response, or its Close.
type call struct {
	span    trace.Span
	foreign bool  // the span of a library or the application, which ends it itself
	own     *Call // the call that the application describes itself and this request belongs to
	mu      sync.Mutex
	reader  *reader       // nil when the response cannot be read (compressed by the application's own choice)
	text    *llmtext.Call // nil while text is off
	ended   bool
}

func (c *call) observe(p []byte) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.ended || c.reader == nil {
		return
	}
	defer func() {
		if recover() != nil {
			c.reader, c.text = nil, nil
		}
	}()
	c.reader.read(p)
	if c.text != nil {
		c.text.Read(p)
	}
	if c.reader.done { // a library may stop at the last event, without reading to the end or closing
		c.finish("")
	}
}

func (c *call) end() { c.fail("") }

func (c *call) fail(kind string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.finish(kind)
}

func (c *call) finish(kind string) {
	if c.ended {
		return
	}
	c.ended = true
	defer func() { _ = recover() }()
	if !c.foreign {
		defer c.span.End()
	}
	var found []attribute.KeyValue
	if in := c.reader; in != nil {
		if in.model != "" {
			found = append(found, attribute.String("gen_ai.response.model", in.model))
		}
		if !c.foreign || c.own != nil || ownSpan(c.span) {
			found = append(found, in.usage()...)
		}
		if kind == "" {
			kind = in.failure
		}
	}
	if c.own != nil {
		if kind != "" && c.reader == nil {
			c.text = nil
		}
		c.own.learn(found, c.text)
		return
	}
	if c.foreign {
		c.add(found)
	} else {
		c.span.SetAttributes(found...)
		if kind != "" {
			c.span.SetAttributes(attribute.String("error.type", kind))
			c.span.SetStatus(codes.Error, "")
		}
	}
	// The attempts of a library with one span for all of them would give that span their text again and again.
	if c.text != nil && (!c.foreign || kind == "" || c.reader != nil) {
		c.text.End(c.span.SpanContext())
	}
}

// ownSpan reports a span of logdrop.StartSpan, which knows only what the application set.
func ownSpan(span trace.Span) bool {
	open, ok := span.(sdktrace.ReadOnlySpan)
	return ok && open.InstrumentationScope().Name == logdrop.ScopeName
}

// body passes a response through and shows the call what the application has read.
type body struct {
	io.ReadCloser
	call *call
}

func (b *body) Read(p []byte) (int, error) {
	n, err := b.ReadCloser.Read(p)
	if n > 0 && n <= len(p) {
		b.call.observe(p[:n])
	}
	if err == io.EOF {
		b.call.end()
	} else if err != nil {
		b.call.fail(errorType(err))
	}
	return n, err
}

func (b *body) Close() error {
	b.call.end()
	return b.ReadCloser.Close()
}
