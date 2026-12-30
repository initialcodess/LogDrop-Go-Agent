package logdropllm

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync"
	"testing"

	"github.com/initialcodess/LogDrop-Go-Agent/internal/llmtext"
	"github.com/initialcodess/LogDrop-Go-Agent/internal/otlptest"
	"github.com/initialcodess/LogDrop-Go-Agent/logdrop"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
)

// ask sends a chat completion that the transport recognises and reads its answer.
func ask(t *testing.T, ctx context.Context, base http.RoundTripper) {
	t.Helper()
	request, _ := http.NewRequestWithContext(ctx, "POST", "http://llm.example/v1/chat/completions",
		strings.NewReader(`{"model":"inner","messages":[{"role":"user","content":"hi"}]}`))
	r, err := (&http.Client{Transport: Transport(base)}).Do(request)
	if err != nil {
		t.Fatal(err)
	}
	read(t, r)
}

func textOf(t *testing.T, texts *gateway, span otlptest.Span) map[string]any {
	t.Helper()
	var found map[string]any
	for _, record := range texts.texts(t) {
		if record.SpanID == span.SpanID {
			if found != nil {
				t.Error("two texts of one call")
			}
			found = record.Attributes
		}
	}
	return found
}

func TestACallTheApplicationDescribes(t *testing.T) {
	for _, text := range []string{"", "true"} {
		a, traces, texts := newAgent(t, text)
		ctx, agent := StartAgent(WithUser(WithConversation(context.Background(), "chat-7"), "user-9"), "support")
		inner, call := StartCall(ctx, "my-company", "my-model")
		messages := []map[string]any{{"role": "system", "content": "Be kind"}, {"role": "user", "content": "private, I am ada@example.com"}}
		call.Tokens(10, 4).CachedTokens(6).ResponseModel("my-model-2").Input(messages).Output("private, write to bob@example.com")
		messages[1]["content"] = "changed later"
		call.Tokens(-1, -1).CachedTokens(-1).ResponseModel("a\nb").RecordError(nil)
		if trace.SpanFromContext(inner) == trace.SpanFromContext(ctx) {
			t.Error("the request belongs to the call")
		}
		call.End()
		call.End()
		call.Tokens(99, 99)
		agent.End()
		flush(a)

		spans := traces.spans(t)
		span := spans["chat my-model"]
		want := map[string]any{"gen_ai.operation.name": "chat", "gen_ai.provider.name": "my-company", "gen_ai.request.model": "my-model",
			"gen_ai.response.model": "my-model-2", "gen_ai.usage.input_tokens": int64(10), "gen_ai.usage.output_tokens": int64(4),
			"gen_ai.usage.cache_read.input_tokens": int64(6), "gen_ai.conversation.id": "chat-7", "logdrop.llm.user_id": "user-9", "gen_ai.agent.name": "support"}
		if len(spans) != 2 || fmt.Sprint(span.Attributes) != fmt.Sprint(want) || span.StatusCode != 0 || span.Kind != 3 ||
			span.ParentSpanID != spans["invoke_agent support"].SpanID {
			t.Errorf("%+v", spans)
		}
		if strings.Contains(fmt.Sprintf("%+v", spans), "private") {
			t.Error("text in a span")
		}
		found := textOf(t, texts, span)
		if text == "" {
			if found != nil || len(texts.bodies) != 0 {
				t.Error("text is off")
			}
			continue
		}
		if found[llmtext.Input] != `[{"role":"system","parts":[{"type":"text","content":"Be kind"}]},{"role":"user","parts":[{"type":"text","content":"private, I am <email>"}]}]` ||
			found[llmtext.Output] != `[{"role":"assistant","parts":[{"type":"text","content":"private, write to <email>"}]}]` {
			t.Errorf("text %v", found)
		}
	}
}

func TestTheInputOfACall(t *testing.T) {
	type turn struct {
		Role    string `json:"role"`
		Content string `json:"content"`
	}
	const hi = `[{"role":"user","parts":[{"type":"text","content":"hi"}]}]`
	for i, input := range []any{"hi", []byte("hi"), []turn{{"user", "hi"}}, `[{"role":"user","content":"hi"}]`, turn{"user", "hi"}, []string{"hi"}} {
		a, traces, texts := newAgent(t, "true")
		_, call := StartCall(context.Background(), "p", "m")
		call.Input(input).End()
		flush(a)
		if found := textOf(t, texts, traces.spans(t)["chat m"]); found[llmtext.Input] != hi || found[llmtext.Output] != nil {
			t.Errorf("%d: %v", i, found)
		}
	}
	a, _, texts := newAgent(t, "true")
	_, call := StartCall(context.Background(), "p", "m")
	call.Input(nil).Input(42).Input(func() {}).Output("")
	call.End()
	flush(a)
	for _, record := range texts.texts(t) {
		if _, has := record.Attributes[llmtext.Output]; has {
			t.Errorf("%v", record.Attributes)
		}
	}
}

func TestAFailedCall(t *testing.T) {
	a, traces, _ := newAgent(t, "")
	_, call := StartCall(context.Background(), "p", "m")
	call.RecordError(errors.New("private failure")).End()
	flush(a)
	span := traces.spans(t)["chat m"]
	if span.Attributes["error.type"] != "*errors.errorString" || span.StatusCode != 2 || strings.Contains(fmt.Sprintf("%+v", span), "private") {
		t.Errorf("%+v", span)
	}
}

func TestARecognisedCallInsideIsNotCountedAgain(t *testing.T) {
	a, traces, texts := newAgent(t, "true")
	ctx, call := StartCall(context.Background(), "mine", "outer")
	ask(t, ctx, reply{"application/json", chat})
	// Also below another span, and a library's own span of the call.
	below, wrapper := logdrop.StartSpan(ctx, "send")
	ask(t, below, reply{"text/event-stream", chatEvents})
	wrapper.End()
	_, library := otel.Tracer("com.anthropic.sdk.go").Start(ctx, "anthropic.messages.create",
		trace.WithAttributes(attribute.String("gen_ai.operation.name", "chat"), attribute.String("gen_ai.request.model", "x"), attribute.Int64("gen_ai.usage.input_tokens", 5)))
	library.End()
	// A tool that runs inside asks for itself.
	toolCtx, tool := StartTool(ctx, "lookup")
	ask(t, toolCtx, reply{"application/json", chat})
	tool.End()
	call.End()
	ask(t, ctx, reply{"application/json", chat}) // after the end
	flush(a)

	spans := traces.spans(t)
	at := spans["chat outer"].Attributes
	if at["gen_ai.provider.name"] != "mine" || at["gen_ai.request.model"] != "outer" || at["gen_ai.response.model"] != "gpt-test-2026" ||
		at["gen_ai.usage.input_tokens"] != int64(100) || at["gen_ai.usage.output_tokens"] != int64(20) {
		t.Errorf("the call learns what is known: %v", at)
	}
	if found := textOf(t, texts, spans["chat outer"]); !strings.Contains(fmt.Sprint(found[llmtext.Input]), "hi") {
		t.Errorf("text %v", found)
	}
	if exported := a.Status().Exported; exported != 6 { // outer, send, the library's, lookup, its call, and the one after the end
		t.Errorf("%d spans: %v", exported, spans)
	}
	if of := spans["anthropic.messages.create"]; of.SpanID == "" || of.Attributes["gen_ai.operation.name"] != nil || of.Attributes["gen_ai.usage.input_tokens"] != nil {
		t.Errorf("%+v", spans)
	}
}

func TestTheApplicationsOwnValuesComeFirst(t *testing.T) {
	a, traces, texts := newAgent(t, "true")
	ctx, call := StartCall(context.Background(), "mine", "outer")
	ask(t, ctx, reply{"application/json", chat})
	call.Tokens(3, 2).ResponseModel("own").Output("mine").End()
	flush(a)
	span := traces.spans(t)["chat outer"]
	if at := span.Attributes; at["gen_ai.usage.input_tokens"] != int64(3) || at["gen_ai.usage.cache_read.input_tokens"] != nil || at["gen_ai.response.model"] != "own" {
		t.Errorf("%v", at)
	}
	if found := textOf(t, texts, span); found[llmtext.Output] != `[{"role":"assistant","parts":[{"type":"text","content":"mine"}]}]` {
		t.Errorf("%v", found)
	}
}

func TestACallInsideACallIsOne(t *testing.T) {
	a, traces, _ := newAgent(t, "")
	ctx, outer := StartCall(context.Background(), "p", "outer")
	ctx, inner := StartCall(ctx, "p", "inner")
	ask(t, ctx, reply{"application/json", chat})
	inner.Tokens(1, 1).End()
	outer.End()
	flush(a)
	if spans := traces.spans(t); len(spans) != 1 || spans["chat outer"].Attributes["gen_ai.usage.input_tokens"] != int64(100) {
		t.Errorf("%+v", spans)
	}
}

func TestTheHTTPRequestIsInsideTheCall(t *testing.T) {
	s := newSetup(t)
	ctx, call := StartCall(context.Background(), "p", "m")
	request, _ := http.NewRequestWithContext(ctx, "POST", s.url+"/ask", strings.NewReader(`{}`))
	r, err := HTTPClient().Do(request)
	if err != nil {
		t.Fatal(err)
	}
	_, _ = io.Copy(io.Discard, r.Body)
	r.Body.Close()
	call.End()
	calls := s.calls(t)
	if len(calls) != 1 || len(s.Ended()) != 2 {
		t.Fatalf("%v", s.Ended())
	}
	for _, span := range s.Ended() {
		if span.InstrumentationScope().Name != scopeName && span.Parent().SpanID() != calls[0].SpanID {
			t.Errorf("%v", span)
		}
	}
}

func TestACallWithBadNamesOrWithoutTheAgent(t *testing.T) {
	var none *Call
	none.Tokens(1, 2).CachedTokens(3).ResponseModel("m").Input("x").Output("y").RecordError(errors.New("x")).End()
	a, traces, _ := newAgent(t, "true")
	for _, bad := range []string{"", " ", "a\nb", strings.Repeat("a", 129)} {
		for _, names := range [][2]string{{bad, "m"}, {"p", bad}} {
			ctx, call := StartCall(context.Background(), names[0], names[1])
			if ctx != context.Background() {
				t.Error("a context of nothing")
			}
			call.Tokens(1, 2).Input("x").Output("y").RecordError(errors.New("x")).End()
		}
	}
	flush(a)
	if spans := traces.spans(t); len(spans) != 0 {
		t.Errorf("%v", spans)
	}

	_ = a.Provider.Shutdown(context.Background()) // tracing is off
	ctx, call := StartCall(nil, "p", "m")         //nolint:staticcheck // on purpose
	ask(t, ctx, reply{"application/json", chat})
	call.Tokens(1, 2).Input("x").Output("y").End()
}

func TestACallFromManyGoroutines(t *testing.T) {
	a, _, _ := newAgent(t, "true")
	ctx, call := StartCall(context.Background(), "p", "m")
	var wg sync.WaitGroup
	for range 20 {
		wg.Go(func() {
			call.Tokens(1, 1).Input("x").Output("y").RecordError(errors.New("x"))
			ask(t, ctx, reply{"application/json", chat})
			call.End()
		})
	}
	wg.Wait()
	flush(a)
	if s := a.Status(); s.Active != 0 {
		t.Errorf("%+v", s)
	}
}
