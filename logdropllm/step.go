package logdropllm

import (
	"context"
	"fmt"
	"sync"

	"github.com/initialcodess/LogDrop-Go-Agent/internal/llmctx"
	"github.com/initialcodess/LogDrop-Go-Agent/internal/llmtext"
	"github.com/initialcodess/LogDrop-Go-Agent/logdrop"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"
)

// WithConversation returns a context whose LLM calls, tools and agents belong to the conversation id. Use an opaque id of
// at most 128 characters, never a name, an email address or a phone number; an invalid id is ignored.
func WithConversation(ctx context.Context, id string) context.Context {
	return llmctx.With(ctx, llmctx.ConversationKey, id)
}

// WithUser returns a context whose LLM calls, tools and agents work for the customer id. Use the user id your app gives
// the LogDrop SDK, so the panel can open that user; never a name, an email address or a phone number.
func WithUser(ctx context.Context, id string) context.Context {
	return llmctx.With(ctx, llmctx.UserKey, id)
}

// Step is one run of an agent or a tool. Every method is safe when tracing does not run, on a nil Step and from several
// goroutines.
type Step struct {
	span              trace.Span
	mu                sync.Mutex
	arguments, result llmtext.Value
	ended             bool
}

// StartAgent starts a run of an agent; the LLM calls and tools that get the returned context are its steps.
//
//	ctx, agent := logdropllm.StartAgent(ctx, "support")
//	defer agent.End()
func StartAgent(ctx context.Context, name string) (context.Context, *Step) {
	ctx, step := startStep(ctx, "invoke_agent", llmctx.AgentKey, name)
	return llmctx.With(ctx, llmctx.AgentKey, name), step
}

// StartTool starts a run of a tool.
//
//	ctx, tool := logdropllm.StartTool(ctx, "get_balance")
//	defer tool.End()
func StartTool(ctx context.Context, name string) (context.Context, *Step) {
	return startStep(ctx, "execute_tool", llmctx.ToolKey, name)
}

// RunTool runs work as the tool name, with its arguments and result, and records the error it returns.
//
//	balance, err := logdropllm.RunTool(ctx, "get_balance", args, func(ctx context.Context) (Balance, error) {
//		return bank.Balance(ctx, args.Account)
//	})
func RunTool[T any](ctx context.Context, name string, arguments any, work func(ctx context.Context) (T, error)) (T, error) {
	ctx, tool := StartTool(ctx, name)
	defer tool.End()
	defer func() {
		if recovered := recover(); recovered != nil {
			tool.fail(fmt.Sprintf("%T", recovered))
			panic(recovered)
		}
	}()
	tool.Arguments(arguments)
	result, err := work(ctx)
	if err != nil {
		tool.RecordError(err)
	} else {
		tool.Result(result)
	}
	return result, err
}

func startStep(ctx context.Context, operation string, key attribute.Key, name string) (context.Context, *Step) {
	if ctx == nil {
		ctx = context.Background()
	}
	if !llmctx.Valid(name) {
		return ctx, &Step{span: trace.SpanFromContext(context.Background())}
	}
	inner, span := otel.Tracer(scopeName, trace.WithInstrumentationVersion(logdrop.Version)).Start(ctx, operation+" "+name,
		trace.WithAttributes(llmctx.OperationKey.String(operation), key.String(name)))
	llmctx.Describe(ctx, span, "")
	if llmctx.CallOf(ctx) != nil {
		inner = llmctx.WithCall(inner, nil) // the model calls of a tool are its own
	}
	return inner, &Step{span: span}
}

// keep copies a value when text is on.
func (s *Step) keep(into *llmtext.Value, value any) {
	if s == nil || value == nil || !s.span.IsRecording() || llmtext.Current() == nil {
		return
	}
	copied := llmtext.ValueOf(value)
	s.mu.Lock()
	defer s.mu.Unlock()
	*into = copied
}

// Arguments gives the arguments of the run: a value for JSON, or a string. They leave the process only with
// LOGDROP_LLM_CONTENT_ENABLED=true, masked, and only for a project that has turned LLM text on.
func (s *Step) Arguments(value any) *Step {
	if s != nil {
		s.keep(&s.arguments, value)
	}
	return s
}

// Result gives the result of the run, under the same conditions as Arguments.
func (s *Step) Result(value any) *Step {
	if s != nil {
		s.keep(&s.result, value)
	}
	return s
}

// RecordError marks the run as failed and records the error's type (for example *fs.PathError), never its message.
func (s *Step) RecordError(err error) *Step {
	if s != nil && err != nil {
		s.fail(errorType(err))
	}
	return s
}

func (s *Step) fail(kind string) {
	s.span.SetAttributes(attribute.String("error.type", kind))
	s.span.SetStatus(codes.Error, "")
}

// finish reports whether this is the first end.
func (s *Step) finish() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	first := !s.ended
	s.ended = true
	return first
}

// End ends the run. Calling it again does nothing.
func (s *Step) End() {
	if s == nil || !s.finish() {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.span.IsRecording() {
		llmtext.Current().Step(s.span.SpanContext(), s.arguments, s.result)
	}
	s.span.End()
}
