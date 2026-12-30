package logdropllm

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"reflect"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/initialcodess/LogDrop-Go-Agent/internal/core"
	"go.opentelemetry.io/otel"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"
)

const (
	chatUsage = `"usage":{"prompt_tokens":100,"completion_tokens":20,"total_tokens":120,"prompt_tokens_details":{"cached_tokens":40},"completion_tokens_details":{"reasoning_tokens":5}}`
	chat      = `{"id":"c","choices":[{"index":0,"message":{"role":"assistant","content":"private \"answer\" {\"model\":\"private\"}"}}],"model":"gpt-test-2026",` + chatUsage + `}`
	response  = `{"id":"r","error":null,"output":[{"type":"message","content":[{"text":"private"}]}],"model":"gpt-test-2026","usage":{"input_tokens":7,"input_tokens_details":{"cached_tokens":2},"output_tokens":3,"output_tokens_details":{"reasoning_tokens":1}}}`
	message   = `{"type":"message","model":"claude-test-1","content":[{"type":"text","text":"private answer"}],"usage":{"input_tokens":10,"output_tokens":6,"cache_read_input_tokens":100,"cache_creation_input_tokens":30,"cache_creation":{"ephemeral_5m_input_tokens":30}}}`
	gemini    = `{"candidates":[{"content":{"parts":[{"text":"private answer"}]}}],"usageMetadata":{"promptTokenCount":11,"candidatesTokenCount":4,"thoughtsTokenCount":6,"cachedContentTokenCount":3,"promptTokensDetails":[{"modality":"TEXT","tokenCount":11}]},"modelVersion":"gemini-test-1"}`

	chatChunk     = `data: {"id":"c","model":"gpt-test-2026","choices":[{"delta":{"content":"private"}}],"usage":null}` + "\n\n"
	chatEvents    = chatChunk + chatChunk + `data: {"model":"gpt-test-2026","choices":[],` + chatUsage + "}\n\ndata: [DONE]\n\n"
	messageEvents = "event: message_start\r\ndata: " + `{"type":"message_start","message":{"model":"claude-test-1","content":[],"usage":{"input_tokens":10,"output_tokens":1,"cache_read_input_tokens":100,"cache_creation_input_tokens":30}}}` + "\r\n\r\n" +
		"event: content_block_delta\r\ndata: " + `{"type":"content_block_delta","delta":{"type":"text_delta","text":"private"}}` + "\r\n\r\n" +
		"event: message_delta\r\ndata: " + `{"type":"message_delta","delta":{"stop_reason":"end_turn"},"usage":{"output_tokens":6}}` + "\r\n\r\n" +
		"event: message_stop\r\ndata: " + `{"type":"message_stop"}` + "\r\n\r\n"
	responseEvents = "event: response.output_text.delta\ndata: " + `{"type":"response.output_text.delta","delta":"private"}` + "\n\n" +
		"event: response.completed\ndata: " + `{"type":"response.completed","response":` + response + "}\n\n"
)

// answers by the last part of the path; a body with "stream":true gets the events.
var answers = map[string][2]string{
	"completions": {chat, chatEvents}, "responses": {response, responseEvents}, "messages": {message, messageEvents},
	"embeddings":                        {`{"data":[{"embedding":[0.1,2]}],"model":"embed-test","usage":{"prompt_tokens":9,"total_tokens":9}}`, ""},
	"gemini-test:generateContent":       {gemini, ""},
	"gemini-test:streamGenerateContent": {"", "data: " + gemini + "\r\n\r\ndata: " + gemini + "\r\n\r\n"},
}

type setup struct {
	*tracetest.SpanRecorder
	url      string
	received *http.Request
	sent     string
}

func newSetup(t *testing.T) *setup {
	t.Helper()
	s := &setup{SpanRecorder: tracetest.NewSpanRecorder()}
	otel.SetTracerProvider(sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(s.SpanRecorder)))
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		raw, _ := io.ReadAll(r.Body)
		s.received, s.sent = r, string(raw)
		if strings.Contains(s.sent, `"broken"`) {
			w.WriteHeader(429)
			_, _ = io.WriteString(w, `{"error":{"type":"private error"}}`)
			return
		}
		a := answers[r.URL.Path[strings.LastIndex(r.URL.Path, "/")+1:]]
		if strings.Contains(s.sent, `"stream":true`) || a[0] == "" {
			w.Header().Set("Content-Type", "text/event-stream; charset=utf-8")
			_, _ = io.WriteString(w, a[1])
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, a[0])
	}))
	t.Cleanup(server.Close)
	s.url = server.URL
	return s
}

func post(t *testing.T, client *http.Client, url, body string) *http.Response {
	t.Helper()
	r, err := client.Post(url, "application/json", strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	return r
}

func read(t *testing.T, r *http.Response) string {
	t.Helper()
	raw, err := io.ReadAll(r.Body)
	r.Body.Close()
	if err != nil {
		t.Fatal(err)
	}
	return string(raw)
}

// calls returns the finished LLM spans as LogDrop exports them, after checking that none carries text.
func (s *setup) calls(t *testing.T) []core.SpanData {
	t.Helper()
	limits, _ := core.MvpLimits(nil)
	var out []core.SpanData
	for _, span := range s.Ended() {
		if raw := fmt.Sprint(span.Name(), span.Attributes(), span.Events(), span.Status()); strings.Contains(raw, "private") {
			t.Errorf("text in %s", raw)
		}
		if span.InstrumentationScope().Name == scopeName {
			out = append(out, core.Snapshot(span, limits, span.Name(), span.Attributes()))
		}
	}
	return out
}

func attributes(s core.SpanData) map[string]any {
	out := map[string]any{}
	for _, a := range s.Attributes {
		out[a.Key] = a.Value
	}
	return out
}

func tokens(input, output, cached, written, reasoning int64) map[string]any {
	out := map[string]any{"gen_ai.usage.input_tokens": input}
	for key, n := range map[string]int64{"output_tokens": output, "cache_read.input_tokens": cached,
		"cache_creation.input_tokens": written, "reasoning.output_tokens": reasoning} {
		if n > 0 {
			out["gen_ai.usage."+key] = n
		}
	}
	return out
}

func TestCalls(t *testing.T) {
	openAI, anthropic, google := tokens(100, 20, 40, 0, 5), tokens(140, 6, 100, 30, 0), tokens(11, 10, 3, 0, 6)
	for _, c := range []struct {
		path, model, name, provider, answered string
		stream                                bool
		tokens                                map[string]any
	}{
		{"/v1/chat/completions", "gpt-test", "chat gpt-test", otherProvider, "gpt-test-2026", false, openAI},
		{"/v1/chat/completions", "gpt-test", "chat gpt-test", otherProvider, "gpt-test-2026", true, openAI},
		{"/v1/responses", "gpt-test", "chat gpt-test", otherProvider, "gpt-test-2026", false, tokens(7, 3, 2, 0, 1)},
		{"/v1/responses", "gpt-test", "chat gpt-test", otherProvider, "gpt-test-2026", true, tokens(7, 3, 2, 0, 1)},
		{"/v1/embeddings", "embed", "embeddings embed", otherProvider, "embed-test", false, tokens(9, 0, 0, 0, 0)},
		{"/v1/messages?beta=true", "claude-test", "chat claude-test", "anthropic", "claude-test-1", false, anthropic},
		{"/v1/messages", "claude-test", "chat claude-test", "anthropic", "claude-test-1", true, anthropic},
		{"/v1beta/models/gemini-test:generateContent", "", "generate_content gemini-test", "gcp.gemini", "gemini-test-1", false, google},
		{"/v1beta/models/gemini-test:streamGenerateContent?alt=sse", "", "generate_content gemini-test", "gcp.gemini", "gemini-test-1", true, google},
	} {
		t.Run(fmt.Sprint(c.path, c.stream), func(t *testing.T) {
			s := newSetup(t)
			body := fmt.Sprintf(`{"messages":[{"role":"user","content":"private prompt","model":"private"}],"metadata":{"model":"private"},"model":%q,"stream":%v}`, c.model, c.stream)
			answer := read(t, post(t, HTTPClient(), s.url+c.path, body))
			path, _, _ := strings.Cut(c.path, "?")
			want := answers[path[strings.LastIndex(path, "/")+1:]][0]
			if c.stream {
				want = answers[path[strings.LastIndex(path, "/")+1:]][1]
			}
			if answer != want || s.sent != body || s.received.ContentLength != int64(len(body)) {
				t.Fatalf("changed: sent %q, answered %q", s.sent, answer)
			}
			calls := s.calls(t)
			if len(calls) != 1 || len(s.Ended()) != 2 {
				t.Fatalf("%d calls in %d spans", len(calls), len(s.Ended()))
			}
			for _, span := range s.Ended() { // the HTTP request is a child of the call
				if span.InstrumentationScope().Name != scopeName && span.Parent().SpanID() != calls[0].SpanID {
					t.Error("the HTTP span is no child")
				}
			}
			got := attributes(calls[0])
			if got["server.address"] != "127.0.0.1" || got["server.port"].(int64) <= 0 {
				t.Errorf("server %v", got)
			}
			delete(got, "server.address")
			delete(got, "server.port")
			operation, model, _ := strings.Cut(c.name, " ")
			expected := map[string]any{"gen_ai.operation.name": operation, "gen_ai.provider.name": c.provider,
				"gen_ai.request.model": model, "gen_ai.response.model": c.answered}
			for key, value := range c.tokens {
				expected[key] = value
			}
			if calls[0].Name != c.name || calls[0].Kind != trace.SpanKindClient || calls[0].StatusCode != 0 || !reflect.DeepEqual(got, expected) {
				t.Errorf("span %q %v\nwant %q %v", calls[0].Name, got, c.name, expected)
			}
		})
	}
}

func TestACallIsCountedOnceAndBelongsToItsRequest(t *testing.T) {
	s := newSetup(t)
	ctx, parent := otel.Tracer("app").Start(context.Background(), "request")
	client := &http.Client{Transport: Transport(Transport(nil))}
	request, _ := http.NewRequestWithContext(ctx, "POST", s.url+"/v1/chat/completions", strings.NewReader(`{"model":"m"}`))
	r, err := client.Do(request)
	if err != nil {
		t.Fatal(err)
	}
	read(t, r)
	if calls := s.calls(t); len(calls) != 1 || calls[0].ParentSpanID != parent.SpanContext().SpanID() {
		t.Fatalf("calls %+v", calls)
	}
}

func TestOtherRequestsAreNoCalls(t *testing.T) {
	s := newSetup(t)
	for _, path := range []string{"/v1/files", "/v1/batches", "/v1/messages/batches", "/v1/messages/count_tokens",
		"/v1/threads/t/messages", "/v1beta/models/gemini-test:countTokens", "/v1/responses/r/cancel"} {
		read(t, post(t, HTTPClient(), s.url+path, `{"model":"m"}`))
	}
	r, err := HTTPClient().Get(s.url + "/v1/chat/completions")
	if err != nil {
		t.Fatal(err)
	}
	read(t, r)
	if calls := s.calls(t); len(calls) != 0 {
		t.Fatalf("calls %+v", calls)
	}
}

func TestFailures(t *testing.T) {
	s := newSetup(t)
	if got := read(t, post(t, HTTPClient(), s.url+"/v1/messages", `{"model":"broken"}`)); !strings.Contains(got, "private error") {
		t.Errorf("answer %q", got)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	canceled, _ := http.NewRequestWithContext(ctx, "POST", s.url+"/v1/messages", strings.NewReader(`{"model":"m"}`))
	if _, err := HTTPClient().Do(canceled); !errors.Is(err, context.Canceled) {
		t.Errorf("error %v", err)
	}
	// Providers answer 200 before a stream fails.
	for _, event := range []string{`{"type":"error","error":{"type":"overloaded_error","message":"private"}}`,
		`{"type":"error","code":"private code","message":"private"}`,
		`{"type":"response.failed","response":{"error":{"code":"server_error","message":"private"}}}`,
		`{"error":{"message":"private","type":"private sentence here"}}`} {
		read(t, post(t, &http.Client{Transport: Transport(answer("data: " + event + "\n\n"))}, s.url+"/v1/messages", `{"model":"m"}`))
	}
	var kinds []any
	for _, c := range s.calls(t) {
		if c.StatusCode != 2 {
			t.Errorf("status %d", c.StatusCode)
		}
		kinds = append(kinds, attributes(c)["error.type"])
	}
	if want := []any{"429", "canceled", "overloaded_error", "_OTHER", "server_error", "_OTHER"}; !reflect.DeepEqual(kinds, want) {
		t.Errorf("error types %v, want %v", kinds, want)
	}
}

// answer is a transport that answers with these events.
type answer string

func (a answer) RoundTrip(*http.Request) (*http.Response, error) {
	return &http.Response{StatusCode: 200, Header: http.Header{"Content-Type": {"text/event-stream"}},
		Body: io.NopCloser(strings.NewReader(string(a)))}, nil
}

func TestStreamsArePassedOnAsTheyArriveAndEndOnce(t *testing.T) {
	s := newSetup(t)
	in, out := io.Pipe()
	client := &http.Client{Transport: Transport(pipe{in})}
	r := post(t, client, s.url+"/v1/chat/completions", `{"model":"m"}`)
	buffer := make([]byte, 4096)
	for _, chunk := range []string{chatChunk, chatChunk[:30], chatChunk[30:]} {
		go func() { _, _ = io.WriteString(out, chunk) }()
		if n, err := r.Body.Read(buffer); err != nil || string(buffer[:n]) != chunk {
			t.Fatalf("read %q %v", buffer[:n], err)
		}
	}
	if len(s.calls(t)) != 0 {
		t.Fatal("the call lasts until its stream ends")
	}
	r.Body.Close() // early
	r.Body.Close()
	calls := s.calls(t)
	if len(calls) != 1 || calls[0].StatusCode != 0 || attributes(calls[0])["gen_ai.response.model"] != "gpt-test-2026" {
		t.Fatalf("calls %+v", calls)
	}

	// OpenAI's library stops at [DONE], and its users seldom close the stream.
	in, out = io.Pipe()
	client.Transport = Transport(pipe{in})
	r = post(t, client, s.url+"/v1/chat/completions", `{"model":"m"}`)
	go func() { _, _ = io.WriteString(out, chatEvents) }()
	if _, err := io.ReadFull(r.Body, make([]byte, len(chatEvents))); err != nil {
		t.Fatal(err)
	}
	if calls = s.calls(t); len(calls) != 2 || attributes(calls[1])["gen_ai.usage.output_tokens"] != int64(20) {
		t.Fatalf("calls %+v", calls)
	}

	r = post(t, &http.Client{Transport: Transport(answer(chatEvents))}, s.url+"/v1/chat/completions", `{"model":"m"}`)
	r = nil // dropped
	for i := 0; i < 100 && len(s.calls(t)) < 3; i++ {
		runtime.GC()
		time.Sleep(10 * time.Millisecond)
	}
	if len(s.calls(t)) != 3 {
		t.Fatal("a dropped response leaves its span open")
	}
}

type pipe struct{ io.ReadCloser }

func (p pipe) RoundTrip(*http.Request) (*http.Response, error) {
	return &http.Response{StatusCode: 200, Header: http.Header{"Content-Type": {"text/event-stream"}}, Body: p}, nil
}

func TestTheRequestBodyIsReadOnlyFromItsCopy(t *testing.T) {
	s := newSetup(t)
	body := `{"model":"m","messages":[]}`
	request, _ := http.NewRequest("POST", s.url+"/v1/chat/completions", io.NopCloser(strings.NewReader(body)))
	r, err := HTTPClient().Do(request)
	if err != nil {
		t.Fatal(err)
	}
	read(t, r)
	calls := s.calls(t)
	if s.sent != body || calls[0].Name != "chat" || attributes(calls[0])["gen_ai.response.model"] != "gpt-test-2026" {
		t.Fatalf("sent %q, call %+v", s.sent, calls[0])
	}
}

func TestReaderKeepsNoTextInAnySplit(t *testing.T) {
	long := `{"messages":["` + strings.Repeat("private ", 1<<16) + `"],"x":"` + strings.Repeat("private ", 1<<16) + `","usage":{"input_tokens":3},"model":"a\/b"}`
	for _, size := range []int{1, 7, 4096} {
		r := &reader{}
		for i := 0; i < len(long); i += size {
			r.read([]byte(long[i:min(i+size, len(long))]))
		}
		if r.model != "a/b" || r.counts["input_tokens"] != 3 || cap(r.text) > 2*maxText {
			t.Errorf("size %d: %q %v, %d bytes", size, r.model, r.counts, cap(r.text))
		}
	}
	// Broken or odd JSON never panics and gives no counts.
	for _, odd := range []string{`{"usage":{"input_tokens":"12","output_tokens":-1,"prompt_tokens":1.5,"completion_tokens":true}}`,
		`]]}}{"usage"`, `{{{{{{{{{{"usage":{`, `{"usage":[{"input_tokens":1}]}`, `"model"`, `{"a":{"b":{"c":{"d":{"e":{"model":"x"}}}}}}`} {
		r := &reader{}
		r.read([]byte(odd))
		if len(r.usage()) != 0 || r.model != "" {
			t.Errorf("%s: %v %q", odd, r.usage(), r.model)
		}
	}
}

func TestProviders(t *testing.T) {
	for raw, want := range map[string]string{
		"https://api.openai.com/v1/responses":                                                                                             "openai",
		"https://x.openai.azure.com/openai/deployments/d/chat/completions?api=1":                                                          "azure.ai.openai",
		"https://api.groq.com/openai/v1/chat/completions":                                                                                 "groq",
		"http://gx10:8000/v1/chat/completions":                                                                                            otherProvider,
		"https://api.openai.com.evil.example/v1/chat/completions":                                                                         otherProvider,
		"https://api.anthropic.com/v1/messages":                                                                                           "anthropic",
		"https://aiplatform.googleapis.com/v1/projects/p/locations/global/publishers/google/models/g:generateContent":                     "gcp.vertex_ai",
		"https://us-east5-aiplatform.googleapis.com/v1/projects/p/locations/us-east5/publishers/anthropic/models/claude:streamRawPredict": "gcp.vertex_ai",
	} {
		u, _ := url.Parse(raw)
		if e, ok := endpointOf(u); !ok || e.provider != want {
			t.Errorf("%s: %+v %v", raw, e, ok)
		}
	}
}
