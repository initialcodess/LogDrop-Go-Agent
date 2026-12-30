// Package librarytest runs the real client libraries against servers of its own. Nothing here calls a provider.
package librarytest

import (
	"compress/gzip"
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/anthropics/anthropic-sdk-go"
	anthropicoption "github.com/anthropics/anthropic-sdk-go/option"
	"github.com/initialcodess/LogDrop-Go-Agent/internal/agent"
	"github.com/initialcodess/LogDrop-Go-Agent/internal/diag"
	"github.com/initialcodess/LogDrop-Go-Agent/internal/export"
	"github.com/initialcodess/LogDrop-Go-Agent/internal/llmtext"
	"github.com/initialcodess/LogDrop-Go-Agent/internal/otlptest"
	"github.com/initialcodess/LogDrop-Go-Agent/logdropllm"
	"github.com/openai/openai-go/v3"
	openaioption "github.com/openai/openai-go/v3/option"
	"github.com/openai/openai-go/v3/responses"
	"github.com/tmc/langchaingo/llms"
	langopenai "github.com/tmc/langchaingo/llms/openai"
	"go.opentelemetry.io/otel"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/trace"
	"go.opentelemetry.io/otel/trace/noop"
	adkagent "google.golang.org/adk/agent"
	"google.golang.org/adk/agent/llmagent"
	"google.golang.org/adk/model/gemini"
	"google.golang.org/adk/runner"
	"google.golang.org/adk/session"
	"google.golang.org/adk/tool"
	"google.golang.org/adk/tool/functiontool"
	"google.golang.org/genai"
)

const (
	openaiChat = `{"id":"1","object":"chat.completion","model":"gpt-real","choices":[{"index":0,"finish_reason":"stop","message":{"role":"assistant","content":"Hello ada@example.com"}}],
		"usage":{"prompt_tokens":10,"completion_tokens":5,"total_tokens":15,"prompt_tokens_details":{"cached_tokens":4}}}`
	openaiStream = "data: {\"id\":\"1\",\"model\":\"gpt-real\",\"choices\":[{\"index\":0,\"delta\":{\"role\":\"assistant\",\"content\":\"Hel\"}}]}\n\n" +
		"data: {\"id\":\"1\",\"model\":\"gpt-real\",\"choices\":[{\"index\":0,\"delta\":{\"content\":\"lo\"}}]}\n\n" +
		"data: {\"id\":\"1\",\"model\":\"gpt-real\",\"choices\":[],\"usage\":{\"prompt_tokens\":10,\"completion_tokens\":5}}\n\ndata: [DONE]\n\n"
	openaiResponse = `{"id":"r","object":"response","status":"completed","model":"gpt-real","output":[{"type":"message","id":"m","role":"assistant","status":"completed","content":[{"type":"output_text","text":"Hello","annotations":[]}]}],
		"usage":{"input_tokens":10,"output_tokens":5,"total_tokens":15}}`
	anthropicMessage = `{"id":"1","type":"message","role":"assistant","model":"claude-real","content":[{"type":"text","text":"Hello"}],"stop_reason":"end_turn",
		"usage":{"input_tokens":3,"output_tokens":5,"cache_read_input_tokens":7,"cache_creation_input_tokens":0}}`
	anthropicStream = "event: message_start\ndata: {\"type\":\"message_start\",\"message\":{\"id\":\"1\",\"type\":\"message\",\"role\":\"assistant\",\"model\":\"claude-real\",\"content\":[],\"usage\":{\"input_tokens\":3,\"output_tokens\":1,\"cache_read_input_tokens\":7}}}\n\n" +
		"event: content_block_start\ndata: {\"type\":\"content_block_start\",\"index\":0,\"content_block\":{\"type\":\"text\",\"text\":\"\"}}\n\n" +
		"event: content_block_delta\ndata: {\"type\":\"content_block_delta\",\"index\":0,\"delta\":{\"type\":\"text_delta\",\"text\":\"Hello\"}}\n\n" +
		"event: content_block_stop\ndata: {\"type\":\"content_block_stop\",\"index\":0}\n\n" +
		"event: message_delta\ndata: {\"type\":\"message_delta\",\"delta\":{\"stop_reason\":\"end_turn\"},\"usage\":{\"output_tokens\":5}}\n\n" +
		"event: message_stop\ndata: {\"type\":\"message_stop\"}\n\n"
	google     = `{"candidates":[{"content":{"role":"model","parts":[{"text":"Hello"}]},"finishReason":"STOP"}],"modelVersion":"gemini-real","usageMetadata":{"promptTokenCount":10,"candidatesTokenCount":5,"totalTokenCount":15}}`
	googleCall = `{"candidates":[{"content":{"role":"model","parts":[{"functionCall":{"name":"get_balance","args":{"account":"1"}}}]},"finishReason":"STOP"}],"modelVersion":"gemini-real","usageMetadata":{"promptTokenCount":8,"candidatesTokenCount":2,"totalTokenCount":10}}`
)

type sent struct {
	mu     sync.Mutex
	bodies [][]byte
}

func (s *sent) Send(body []byte, _ string) export.Attempt {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.bodies = append(s.bodies, body)
	return export.Attempt{Status: 200}
}

func (s *sent) Close() {}

// run is the whole agent around one test.
type run struct {
	t            *testing.T
	agent        *agent.Agent
	traces, text *sent
}

// provider is the one of the running test. ADK keeps the tracer of the first global provider for good, as an application
// has only one.
var provider atomic.Pointer[sdktrace.TracerProvider]

type switching struct{ noop.TracerProvider }

func (switching) Tracer(name string, options ...trace.TracerOption) trace.Tracer {
	return switchingTracer{name: name, options: options}
}

type switchingTracer struct {
	noop.Tracer
	name    string
	options []trace.TracerOption
}

func (s switchingTracer) Start(ctx context.Context, name string, options ...trace.SpanStartOption) (context.Context, trace.Span) {
	return provider.Load().Tracer(s.name, s.options...).Start(ctx, name, options...)
}

func init() { otel.SetTracerProvider(switching{}) }

func start(t *testing.T) *run {
	r := &run{t: t, traces: &sent{}, text: &sent{}}
	settings := agent.ParseSettings(map[string]string{"LOGDROP_ENDPOINT": "https://otel.example.com", "LOGDROP_INGEST_KEY": "ldtk_test",
		"LOGDROP_SERVICE": "assistant", "LOGDROP_LLM_CONTENT_ENABLED": "true"})
	a, err := agent.NewWithText(settings, diag.New(func(string) {}, nil), r.traces, nil, r.text)
	if err != nil {
		t.Fatal(err)
	}
	r.agent = a
	provider.Store(a.Provider)
	llmtext.Use(llmtext.NewRecorder(a.LLMText))
	t.Cleanup(func() {
		llmtext.Use(nil)
		a.ShutdownLogs(time.Second)
		_ = a.Provider.Shutdown(context.Background())
	})
	return r
}

// spans returns the LLM spans; the HTTP requests below them have spans of their own (logdrop.Transport).
func (r *run) spans() []otlptest.Span {
	r.t.Helper()
	r.agent.Flush(5 * time.Second)
	if s := r.agent.Status(); s.Active != 0 {
		r.t.Errorf("%d spans left open", s.Active)
	}
	var found []otlptest.Span
	for _, body := range r.traces.bodies {
		request, err := otlptest.Decode(body)
		if err != nil {
			r.t.Fatal(err)
		}
		for _, span := range request.Spans {
			if span.Attributes["gen_ai.operation.name"] != nil {
				found = append(found, span)
			}
		}
	}
	return found
}

func (r *run) texts() []otlptest.LogRecord {
	r.t.Helper()
	r.agent.FlushLogs(5 * time.Second)
	var found []otlptest.LogRecord
	for _, body := range r.text.bodies {
		request, err := otlptest.DecodeLogs(body)
		if err != nil {
			r.t.Fatal(err)
		}
		found = append(found, request.Records...)
	}
	return found
}

// one checks that the call has exactly one span and one text, with the given names and counts.
func (r *run) one(name, provider, model string, input, output int64) otlptest.Span {
	r.t.Helper()
	spans, texts := r.spans(), r.texts()
	if len(spans) != 1 || len(texts) != 1 {
		r.t.Fatalf("%d spans, %d texts: %+v", len(spans), len(texts), spans)
	}
	at := spans[0].Attributes
	if spans[0].Name != name || at["gen_ai.provider.name"] != provider || at["gen_ai.response.model"] != model ||
		at["gen_ai.usage.input_tokens"] != input || at["gen_ai.usage.output_tokens"] != output || at["server.address"] != "127.0.0.1" ||
		at["gen_ai.conversation.id"] != "chat-7" {
		r.t.Errorf("%s %v", spans[0].Name, at)
	}
	if texts[0].SpanID != spans[0].SpanID || !strings.Contains(fmt.Sprint(texts[0].Attributes["gen_ai.output.messages"]), "Hello") ||
		!strings.Contains(fmt.Sprint(texts[0].Attributes["gen_ai.input.messages"]), "Hi there") || strings.Contains(fmt.Sprint(texts), "ada@") {
		r.t.Errorf("text %v", texts[0].Attributes)
	}
	return spans[0]
}

// server answers with bodies in turn, the last one again and again; a number is an error status.
func server(t *testing.T, kind string, bodies ...string) string {
	var mu sync.Mutex
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		mu.Lock()
		body := bodies[0]
		if len(bodies) > 1 {
			bodies = bodies[1:]
		}
		mu.Unlock()
		if len(body) == 3 {
			w.Header().Set("Content-Type", "application/json")
			w.Header().Set("Retry-After-Ms", "1")
			w.WriteHeader(map[string]int{"500": 500, "400": 400}[body])
			_, _ = io.WriteString(w, `{"error":{"message":"private detail","type":"x"}}`)
			return
		}
		w.Header().Set("Content-Type", kind)
		if strings.Contains(r.Header.Get("Accept-Encoding"), "gzip") {
			w.Header().Set("Content-Encoding", "gzip")
			z := gzip.NewWriter(w)
			defer z.Close()
			_, _ = io.WriteString(z, body)
			return
		}
		_, _ = io.WriteString(w, body)
	}))
	t.Cleanup(s.Close)
	return s.URL
}

var ctx = logdropllm.WithConversation(context.Background(), "chat-7")

func openaiClient(url string) *openai.Client {
	client := openai.NewClient(openaioption.WithAPIKey("test"), openaioption.WithBaseURL(url+"/v1"), openaioption.WithHTTPClient(logdropllm.HTTPClient()))
	return &client
}

func ask() openai.ChatCompletionNewParams {
	return openai.ChatCompletionNewParams{Model: "gpt-x", Messages: []openai.ChatCompletionMessageParamUnion{openai.UserMessage("Hi there")}}
}

func TestOpenAI(t *testing.T) {
	t.Run("chat", func(t *testing.T) {
		r := start(t)
		answer, err := openaiClient(server(t, "application/json", openaiChat)).Chat.Completions.New(ctx, ask())
		if err != nil || answer.Choices[0].Message.Content != "Hello ada@example.com" {
			t.Fatal(answer, err)
		}
		if at := r.one("chat gpt-x", "openai_compatible", "gpt-real", 10, 5).Attributes; at["gen_ai.usage.cache_read.input_tokens"] != int64(4) {
			t.Errorf("%v", at)
		}
	})
	t.Run("stream", func(t *testing.T) {
		r := start(t)
		params := ask()
		params.StreamOptions = openai.ChatCompletionStreamOptionsParam{IncludeUsage: openai.Bool(true)}
		stream := openaiClient(server(t, "text/event-stream", openaiStream)).Chat.Completions.NewStreaming(ctx, params)
		var text string
		for stream.Next() {
			for _, choice := range stream.Current().Choices {
				text += choice.Delta.Content
			}
		}
		if stream.Err() != nil || text != "Hello" {
			t.Fatal(text, stream.Err())
		}
		r.one("chat gpt-x", "openai_compatible", "gpt-real", 10, 5)
	})
	t.Run("responses", func(t *testing.T) {
		r := start(t)
		answer, err := openaiClient(server(t, "application/json", openaiResponse)).Responses.New(ctx, responses.ResponseNewParams{Model: "gpt-x",
			Input: responses.ResponseNewParamsInputUnion{OfString: openai.String("Hi there")}})
		if err != nil || answer.OutputText() != "Hello" {
			t.Fatal(answer, err)
		}
		r.one("chat gpt-x", "openai_compatible", "gpt-real", 10, 5)
	})
	t.Run("retry", func(t *testing.T) { // each attempt has its span, only the answered one has tokens
		r := start(t)
		if _, err := openaiClient(server(t, "application/json", "500", openaiChat)).Chat.Completions.New(ctx, ask()); err != nil {
			t.Fatal(err)
		}
		spans := r.spans()
		if len(spans) != 2 || spans[0].Attributes["error.type"] != "500" || spans[0].Attributes["gen_ai.usage.input_tokens"] != nil ||
			spans[1].Attributes["gen_ai.usage.input_tokens"] != int64(10) || strings.Contains(fmt.Sprintf("%+v", spans), "private detail") {
			t.Errorf("%+v", spans)
		}
	})
	t.Run("stream closed early", func(t *testing.T) {
		r := start(t)
		stream := openaiClient(server(t, "text/event-stream", openaiStream)).Chat.Completions.NewStreaming(ctx, ask())
		stream.Next()
		_ = stream.Close()
		if spans := r.spans(); len(spans) != 1 || spans[0].Attributes["gen_ai.response.model"] != "gpt-real" {
			t.Errorf("%+v", spans)
		}
	})
}

func anthropicParams() anthropic.MessageNewParams {
	return anthropic.MessageNewParams{Model: "claude-x", MaxTokens: 10, Messages: []anthropic.MessageParam{anthropic.NewUserMessage(anthropic.NewTextBlock("Hi there"))}}
}

func anthropicClient(url string, options ...anthropicoption.RequestOption) *anthropic.Client {
	client := anthropic.NewClient(append([]anthropicoption.RequestOption{anthropicoption.WithAPIKey("test"), anthropicoption.WithBaseURL(url)}, options...)...)
	return &client
}

// Anthropic's library makes a span of its own for every call: with our HTTP client that one span is completed.
func TestAnthropic(t *testing.T) {
	ours := anthropicoption.WithHTTPClient(logdropllm.HTTPClient())
	t.Run("message", func(t *testing.T) {
		r := start(t)
		if _, err := anthropicClient(server(t, "application/json", anthropicMessage), ours).Messages.New(ctx, anthropicParams()); err != nil {
			t.Fatal(err)
		}
		r.one("chat claude-x", "anthropic", "claude-real", 10, 5)
	})
	t.Run("stream", func(t *testing.T) {
		r := start(t)
		stream := anthropicClient(server(t, "text/event-stream", anthropicStream), ours).Messages.NewStreaming(ctx, anthropicParams())
		for stream.Next() {
		}
		if stream.Err() != nil {
			t.Fatal(stream.Err())
		}
		_ = stream.Close()
		r.one("chat claude-x", "anthropic", "claude-real", 10, 5)
	})
	t.Run("retry is one call", func(t *testing.T) {
		r := start(t)
		if _, err := anthropicClient(server(t, "application/json", "500", anthropicMessage), ours).Messages.New(ctx, anthropicParams()); err != nil {
			t.Fatal(err)
		}
		if span := r.one("chat claude-x", "anthropic", "claude-real", 10, 5); span.Attributes["error.type"] != nil {
			t.Errorf("%v", span.Attributes)
		}
	})
	t.Run("error", func(t *testing.T) {
		r := start(t)
		if _, err := anthropicClient(server(t, "application/json", "400"), ours).Messages.New(ctx, anthropicParams()); err == nil {
			t.Fatal("no error")
		}
		if spans := r.spans(); len(spans) != 1 || spans[0].StatusCode != 2 || strings.Contains(fmt.Sprintf("%+v", spans), "private detail") {
			t.Errorf("%+v", spans)
		}
	})
	t.Run("without our client", func(t *testing.T) {
		r := start(t)
		if _, err := anthropicClient(server(t, "application/json", anthropicMessage)).Messages.New(ctx, anthropicParams()); err != nil {
			t.Fatal(err)
		}
		spans := r.spans()
		if len(spans) != 1 {
			t.Fatalf("%+v", spans)
		}
		at := spans[0].Attributes
		if spans[0].Name != "chat claude-x" || at["gen_ai.provider.name"] != "anthropic" || at["gen_ai.usage.input_tokens"] != int64(10) ||
			at["gen_ai.usage.output_tokens"] != int64(5) || at["gen_ai.conversation.id"] != "chat-7" || len(r.texts()) != 0 {
			t.Errorf("%s %v", spans[0].Name, at)
		}
	})
}

func googleConfig(url string, client *http.Client) *genai.ClientConfig {
	return &genai.ClientConfig{APIKey: "test", Backend: genai.BackendGeminiAPI, HTTPClient: client, HTTPOptions: genai.HTTPOptions{BaseURL: url}}
}

func TestGoogle(t *testing.T) {
	for _, streamed := range []bool{false, true} {
		t.Run(fmt.Sprint("stream ", streamed), func(t *testing.T) {
			r := start(t)
			kind, body := "application/json", google
			if streamed {
				kind, body = "text/event-stream", "data: "+google+"\n\n"
			}
			client, err := genai.NewClient(ctx, googleConfig(server(t, kind, body), logdropllm.HTTPClient()))
			if err != nil {
				t.Fatal(err)
			}
			if streamed {
				for _, err := range client.Models.GenerateContentStream(ctx, "gemini-x", genai.Text("Hi there"), nil) {
					if err != nil {
						t.Fatal(err)
					}
				}
			} else if answer, err := client.Models.GenerateContent(ctx, "gemini-x", genai.Text("Hi there"), nil); err != nil || answer.Text() != "Hello" {
				t.Fatal(answer, err)
			}
			r.one("generate_content gemini-x", "gcp.gemini", "gemini-real", 10, 5)
		})
	}
}

func TestLangChainGo(t *testing.T) {
	r := start(t)
	model, err := langopenai.New(langopenai.WithToken("test"), langopenai.WithModel("gpt-x"), langopenai.WithBaseURL(server(t, "application/json", openaiChat)+"/v1"),
		langopenai.WithHTTPClient(logdropllm.HTTPClient()))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := llms.GenerateFromSinglePrompt(ctx, model, "Hi there"); err != nil {
		t.Fatal(err)
	}
	r.one("chat gpt-x", "openai_compatible", "gpt-real", 10, 5)
}

// ADK makes spans for its agents, model calls and tools; with our HTTP client the model calls are not counted twice.
func TestADK(t *testing.T) {
	for _, ours := range []bool{false, true} {
		t.Run(fmt.Sprint("our client ", ours), func(t *testing.T) {
			r := start(t)
			var client *http.Client
			if ours {
				client = logdropllm.HTTPClient()
			}
			model, err := gemini.NewModel(ctx, "gemini-x", googleConfig(server(t, "application/json", googleCall, google), client))
			if err != nil {
				t.Fatal(err)
			}
			type args struct {
				Account string `json:"account"`
			}
			balance, err := functiontool.New(functiontool.Config{Name: "get_balance", Description: "The balance"},
				func(tool.Context, args) (map[string]any, error) { return map[string]any{"balance": 42}, nil })
			if err != nil {
				t.Fatal(err)
			}
			bot, err := llmagent.New(llmagent.Config{Name: "support", Model: model, Tools: []tool.Tool{balance}})
			if err != nil {
				t.Fatal(err)
			}
			sessions := session.InMemoryService()
			created, err := sessions.Create(ctx, &session.CreateRequest{AppName: "app", UserID: "u"})
			if err != nil {
				t.Fatal(err)
			}
			run, err := runner.New(runner.Config{AppName: "app", Agent: bot, SessionService: sessions})
			if err != nil {
				t.Fatal(err)
			}
			for _, err := range run.Run(context.Background(), "u", created.Session.ID(), genai.NewContentFromText("Hi there", "user"), adkagent.RunConfig{}) {
				if err != nil {
					t.Fatal(err)
				}
			}
			operations := map[any]int{}
			for _, span := range r.spans() {
				at := span.Attributes
				operation := at["gen_ai.operation.name"]
				operations[operation]++
				if at["gen_ai.conversation.id"] != created.Session.ID() || at["gen_ai.agent.name"] != "support" {
					t.Errorf("%s %v", span.Name, at)
				}
				if operation == "generate_content" && (at["gen_ai.provider.name"] != "gcp.gemini" || at["gen_ai.usage.input_tokens"] == nil) {
					t.Errorf("%s %v", span.Name, at)
				}
			}
			if operations["invoke_agent"] != 1 || operations["execute_tool"] != 1 || operations["generate_content"] != 2 || operations["chat"] != 0 {
				t.Errorf("operations %v", operations)
			}
			if texts := r.texts(); ours && len(texts) != 2 || !ours && len(texts) != 0 {
				t.Errorf("%d texts", len(texts))
			}
		})
	}
}

func TestManyCallsAtOnce(t *testing.T) {
	r := start(t)
	client := openaiClient(server(t, "application/json", openaiChat))
	var wg sync.WaitGroup
	for range 40 {
		wg.Go(func() {
			if _, err := client.Chat.Completions.New(ctx, ask()); err != nil {
				t.Error(err)
			}
		})
	}
	wg.Wait()
	if spans, texts := len(r.spans()), len(r.texts()); spans != 40 || texts != 40 {
		t.Errorf("%d spans, %d texts", spans, texts)
	}
}
