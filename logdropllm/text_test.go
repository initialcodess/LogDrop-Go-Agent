package logdropllm

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/initialcodess/LogDrop-Go-Agent/internal/agent"
	"github.com/initialcodess/LogDrop-Go-Agent/internal/diag"
	"github.com/initialcodess/LogDrop-Go-Agent/internal/export"
	"github.com/initialcodess/LogDrop-Go-Agent/internal/llmtext"
	"github.com/initialcodess/LogDrop-Go-Agent/internal/otlptest"
	"github.com/initialcodess/LogDrop-Go-Agent/logdrop"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/trace"
)

// gateway keeps what the agent sends.
type gateway struct {
	mu     sync.Mutex
	bodies [][]byte
	answer export.Attempt
}

func (g *gateway) Send(body []byte, _ string) export.Attempt {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.bodies = append(g.bodies, body)
	if g.answer.Status == 0 {
		return export.Attempt{Status: 200}
	}
	return g.answer
}

func (g *gateway) Close() {}

func (g *gateway) texts(t *testing.T) []otlptest.LogRecord {
	t.Helper()
	g.mu.Lock()
	defer g.mu.Unlock()
	var out []otlptest.LogRecord
	for _, body := range g.bodies {
		request, err := otlptest.DecodeLogs(body)
		if err != nil {
			t.Fatal(err)
		}
		if request.Resource["service.name"] != "assistant" {
			t.Errorf("resource %v", request.Resource)
		}
		out = append(out, request.Records...)
	}
	return out
}

func (g *gateway) spans(t *testing.T) map[string]otlptest.Span {
	t.Helper()
	g.mu.Lock()
	defer g.mu.Unlock()
	out := map[string]otlptest.Span{}
	for _, body := range g.bodies {
		request, err := otlptest.Decode(body)
		if err != nil {
			t.Fatal(err)
		}
		for _, s := range request.Spans {
			out[s.Name] = s
		}
	}
	return out
}

// newAgent runs the whole agent with text on or off.
func newAgent(t *testing.T, text string) (a *agent.Agent, traces, texts *gateway) {
	t.Helper()
	traces, texts = &gateway{}, &gateway{}
	settings := agent.ParseSettings(map[string]string{"LOGDROP_ENDPOINT": "https://otel.example.com", "LOGDROP_INGEST_KEY": "ldtk_test",
		"LOGDROP_SERVICE": "assistant", "LOGDROP_LLM_CONTENT_ENABLED": text})
	if settings.LLMTextEndpoint != "https://otel.example.com/v1/llm-content" {
		t.Fatal(settings.LLMTextEndpoint)
	}
	a, err := agent.NewWithText(settings, diag.New(func(string) {}, nil), traces, nil, texts)
	if err != nil {
		t.Fatal(err)
	}
	otel.SetTracerProvider(a.Provider)
	if a.LLMText != nil {
		llmtext.Use(llmtext.NewRecorder(a.LLMText))
	}
	t.Cleanup(func() {
		llmtext.Use(nil)
		a.ShutdownLogs(time.Second)
		_ = a.Provider.Shutdown(context.Background())
	})
	return a, traces, texts
}

func flush(a *agent.Agent) {
	a.Flush(5 * time.Second)
	a.FlushLogs(5 * time.Second)
}

// reply answers every request with one body.
type reply struct{ kind, body string }

func (r reply) RoundTrip(request *http.Request) (*http.Response, error) {
	if request.Body != nil {
		_, _ = io.Copy(io.Discard, request.Body)
	}
	return &http.Response{StatusCode: 200, Header: http.Header{"Content-Type": {r.kind}}, Body: io.NopCloser(strings.NewReader(r.body))}, nil
}

type sharedCases struct {
	Calls []struct {
		Name, Protocol, Operation string
		Request, Response         json.RawMessage
		Events                    []json.RawMessage
		Expected                  struct {
			Attributes, Content map[string]any
			Truncated           bool
		}
	}
	Endpoints []struct {
		URL                 string
		Operation, Provider *string
	}
}

func shared(t *testing.T) (cases sharedCases) {
	t.Helper()
	raw, err := os.ReadFile("../conformance/llm/llm-calls.json")
	if err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(raw, &cases); err != nil {
		t.Fatal(err)
	}
	return cases
}

// The shared cases, through the transport and the whole agent.
func TestSharedCalls(t *testing.T) {
	paths := map[string]string{"chat": "/v1/chat/completions", "embeddings": "/v1/embeddings", "text_completion": "/v1/completions",
		"generate_content": "/v1beta/models/gemini:generateContent"}
	for _, c := range shared(t).Calls {
		t.Run(c.Name, func(t *testing.T) {
			a, traces, texts := newAgent(t, "true")
			path, r := paths[c.Operation], reply{"application/json", string(c.Response)}
			if c.Protocol == "anthropic" {
				path = "/v1/messages"
			}
			if c.Events != nil {
				r = reply{kind: "text/event-stream"}
				for _, event := range c.Events {
					var line bytes.Buffer // the file is indented, a stream has one line per event
					if err := json.Compact(&line, event); err != nil {
						t.Fatal(err)
					}
					r.body += "data: " + line.String() + "\n\n"
				}
			}
			read(t, post(t, &http.Client{Transport: Transport(r)}, "http://llm.example"+path, string(c.Request)))
			flush(a)
			records, spans := texts.texts(t), traces.spans(t)
			if len(records) != 1 || len(spans) != 1 {
				t.Fatalf("%d texts, %d spans", len(records), len(spans))
			}
			record := records[0]
			for _, span := range spans {
				if span.SpanID != record.SpanID || span.TraceID != record.TraceID || record.Scope != "logdrop-llm-content" || record.SeverityNumber != 9 {
					t.Errorf("record %+v", record)
				}
				got := map[string]any{}
				for key, value := range span.Attributes {
					if strings.HasPrefix(key, "gen_ai.usage.") || key == "gen_ai.response.model" {
						if n, ok := value.(int64); ok {
							value = float64(n)
						}
						got[key] = value
					}
				}
				if !reflect.DeepEqual(got, c.Expected.Attributes) {
					t.Errorf("attributes %v\nwant %v", got, c.Expected.Attributes)
				}
			}
			cut, _ := record.Attributes[llmtext.Truncated].(bool)
			delete(record.Attributes, llmtext.Truncated)
			got := map[string]any{}
			for key, value := range record.Attributes {
				var parsed any
				if err := json.Unmarshal([]byte(value.(string)), &parsed); err != nil {
					t.Fatal(err)
				}
				got[key] = parsed
			}
			if cut != c.Expected.Truncated || !reflect.DeepEqual(got, c.Expected.Content) {
				t.Errorf("cut %v, content %.2000v\nwant %.2000v", cut, got, c.Expected.Content)
			}
		})
	}
}

func TestSharedEndpoints(t *testing.T) {
	for _, c := range shared(t).Endpoints {
		u, _ := url.Parse(c.URL)
		e, ok := endpointOf(u)
		if ok != (c.Operation != nil) || ok && (e.operation != *c.Operation || e.provider != *c.Provider) {
			t.Errorf("%s: %+v %v", c.URL, e, ok)
		}
	}
}

func TestStepsOfAConversation(t *testing.T) {
	a, traces, texts := newAgent(t, "true")
	ctx := WithUser(WithConversation(context.Background(), "chat-7"), "user-9")
	ctx, support := StartAgent(ctx, "support")
	client := &http.Client{Transport: Transport(reply{"application/json", chat})}
	send := func(ctx context.Context) {
		request, _ := http.NewRequestWithContext(ctx, "POST", "http://llm.example/v1/chat/completions", strings.NewReader(`{"model":"m"}`))
		r, err := client.Do(request)
		if err != nil {
			t.Fatal(err)
		}
		read(t, r)
	}
	send(ctx)
	balance, err := RunTool(ctx, "get_balance", map[string]any{"account": 1, "token": "abc"}, func(context.Context) (int, error) { return 42, nil })
	if balance != 42 || err != nil {
		t.Fatal(balance, err)
	}
	failure := errors.New("private failure")
	if _, err := RunTool(ctx, "transfer", nil, func(context.Context) (string, error) { return "", failure }); err != failure {
		t.Fatal(err)
	}
	func() {
		defer func() {
			if recover() != "private panic" {
				t.Error("the panic is the application's")
			}
		}()
		_, _ = RunTool(ctx, "explode", nil, func(context.Context) (int, error) { panic("private panic") })
	}()
	support.End()
	support.End()
	flush(a)
	spans := traces.spans(t)
	if len(spans) != 5 {
		t.Fatalf("spans %v", spans)
	}
	for name, span := range spans {
		at := span.Attributes
		if at["gen_ai.conversation.id"] != "chat-7" || at["logdrop.llm.user_id"] != "user-9" || at["gen_ai.agent.name"] != "support" {
			t.Errorf("%s %v", name, at)
		}
		if name != "invoke_agent support" && span.ParentSpanID != spans["invoke_agent support"].SpanID {
			t.Errorf("%s is no step of the agent", name)
		}
		if strings.Contains(fmt.Sprintf("%+v", span), "private") {
			t.Errorf("text in %+v", span)
		}
	}
	if at := spans["execute_tool transfer"].Attributes; at["error.type"] != "*errors.errorString" || at["gen_ai.tool.name"] != "transfer" || at["gen_ai.operation.name"] != "execute_tool" {
		t.Errorf("transfer %v", at)
	}
	if spans["execute_tool explode"].Attributes["error.type"] != "string" {
		t.Error("a panic is a failure")
	}
	for _, record := range texts.texts(t) {
		if record.SpanID == spans["execute_tool get_balance"].SpanID {
			if record.Attributes[llmtext.Arguments] != `{"account":1,"token":"<secret>"}` || record.Attributes[llmtext.Result] != "42" {
				t.Errorf("tool text %v", record.Attributes)
			}
			return
		}
	}
	t.Error("no text of the tool")
}

func TestNothingBreaksWithoutTheAgentOrWithBadNames(t *testing.T) {
	if ctx := WithConversation(context.Background(), " "); ctx != context.Background() {
		t.Error("a blank id")
	}
	if ctx := WithUser(nil, strings.Repeat("a", 129)); ctx == nil { //nolint:staticcheck // on purpose
		t.Error("nil context")
	}
	a, traces, _ := newAgent(t, "")
	_, step := StartTool(context.Background(), "a\nb")
	step.Arguments(1).Result(2).RecordError(errors.New("x")).End()
	var none *Step
	none.Arguments(1).Result(2).RecordError(errors.New("x")).End()
	flush(a)
	if len(traces.spans(t)) != 0 || logdrop.IsAgentAttached() {
		t.Error("a span with a bad name")
	}
}

func TestTextIsOffByDefaultAndStopsWhenRefused(t *testing.T) {
	for _, value := range []string{"", "false", "1", "yes"} {
		if a, _, _ := newAgent(t, value); a.LLMText != nil || llmtext.Current() != nil || a.Status().LLMTextEnabled {
			t.Errorf("%q turns text on", value)
		}
	}
	a, _, texts := newAgent(t, " TRUE ")
	texts.answer = export.Attempt{Status: 403, Reason: "llm-content-disabled"}
	client := &http.Client{Transport: Transport(reply{"application/json", chat})}
	for range 3 {
		read(t, post(t, client, "http://llm.example/v1/chat/completions", `{"model":"m","messages":[{"role":"user","content":"hi"}]}`))
		flush(a)
	}
	if len(texts.bodies) != 1 || llmtext.Current() != nil || a.Status().TextsDropped != 1 {
		t.Errorf("%d requests, %+v", len(texts.bodies), a.Status())
	}
}

// A library or an application that has a span for the call keeps it: one call, one span.
func TestASpanThatStandsForTheCallIsCompleted(t *testing.T) {
	a, traces, texts := newAgent(t, "true")
	ctx, span := logdrop.StartSpan(WithConversation(context.Background(), "chat-7"), "ask")
	span.Attribute("gen_ai.operation.name", "chat").Attribute("gen_ai.request.model", "mine")
	request, _ := http.NewRequestWithContext(ctx, "POST", "https://api.openai.com/v1/chat/completions", strings.NewReader(`{"model":"m","messages":[{"role":"user","content":"hi"}]}`))
	r, err := (&http.Client{Transport: Transport(reply{"application/json", chat})}).Do(request)
	if err != nil {
		t.Fatal(err)
	}
	read(t, r)
	span.End()
	flush(a)
	spans := traces.spans(t)
	at := spans["ask"].Attributes
	if len(spans) != 1 || at["gen_ai.request.model"] != "mine" || at["gen_ai.provider.name"] != "openai" || at["gen_ai.usage.input_tokens"] != int64(100) ||
		at["gen_ai.response.model"] != "gpt-test-2026" || at["gen_ai.conversation.id"] != "chat-7" {
		t.Errorf("spans %+v", spans)
	}
	if records := texts.texts(t); len(records) != 1 || records[0].SpanID != spans["ask"].SpanID {
		t.Errorf("texts %+v", records)
	}
}

func TestOpenAIsOwnConversation(t *testing.T) {
	for _, text := range []string{"", "true"} {
		for _, body := range []string{`{"model":"m","conversation":"conv_1"}`, `{"conversation":{"id":"conv_1"},"model":"m"}`} {
			a, traces, _ := newAgent(t, text)
			read(t, post(t, &http.Client{Transport: Transport(reply{"application/json", response})}, "http://llm.example/v1/responses", body))
			flush(a)
			if got := traces.spans(t)["chat m"].Attributes["gen_ai.conversation.id"]; got != "conv_1" {
				t.Errorf("%s: %v", body, got)
			}
		}
	}
}

func TestStepsFromManyGoroutines(t *testing.T) {
	a, _, _ := newAgent(t, "true")
	ctx, step := StartAgent(context.Background(), "busy")
	var wg sync.WaitGroup
	for i := range 20 {
		wg.Go(func() {
			step.Arguments(i).Result(i)
			_, _ = RunTool(ctx, "tool", i, func(ctx context.Context) (trace.SpanContext, error) { return trace.SpanContextFromContext(ctx), nil })
			step.End()
		})
	}
	wg.Wait()
	flush(a)
	if s := a.Status(); s.TextsExported != 21 || s.Active != 0 {
		t.Errorf("status %+v", s)
	}
}
