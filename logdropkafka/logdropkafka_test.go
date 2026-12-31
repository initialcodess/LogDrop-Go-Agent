package logdropkafka

import (
	"context"
	"errors"
	"io"
	"sync/atomic"
	"testing"

	"github.com/segmentio/kafka-go"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"
	"go.opentelemetry.io/otel/trace/noop"
)

// provider stands in for the LogDrop agent's tracer provider: it counts the spans the package starts and answers for
// LOGDROP_DISABLED_INSTRUMENTATIONS the way the agent's does.
type provider struct {
	noop.TracerProvider
	off     bool
	started *atomic.Int64
}

type counting struct {
	noop.Tracer
	started *atomic.Int64
}

func (p provider) Tracer(string, ...trace.TracerOption) trace.Tracer {
	return counting{started: p.started}
}

func (p provider) LogDropInstrumentationDisabled(name string) bool {
	return p.off && name == "logdropkafka"
}

func (t counting) Start(ctx context.Context, name string, options ...trace.SpanStartOption) (context.Context, trace.Span) {
	t.started.Add(1)
	return t.Tracer.Start(ctx, name, options...)
}

type key struct{}

func traceparent(message kafka.Message) string { return headers{&message}.Get("traceparent") }

func TestSwitchedOffTheCallsGoToTheLibraryAsTheyAre(t *testing.T) {
	otel.SetTextMapPropagator(propagation.TraceContext{})
	caller := trace.NewSpanContext(trace.SpanContextConfig{TraceID: trace.TraceID{1}, SpanID: trace.SpanID{2}, TraceFlags: trace.FlagsSampled})
	ctx := context.WithValue(trace.ContextWithSpanContext(context.Background(), caller), key{}, "request")
	// A closed writer answers at once, without a broker.
	writer := &kafka.Writer{Addr: kafka.TCP("127.0.0.1:9"), Topic: "orders"}
	if err := writer.Close(); err != nil {
		t.Fatal(err)
	}
	failed := errors.New("handler failed")

	for _, off := range []bool{false, true} {
		var started atomic.Int64
		otel.SetTracerProvider(provider{off: off, started: &started})

		messages := []kafka.Message{{Value: []byte("body")}}
		if err := WriteMessages(ctx, writer, messages...); !errors.Is(err, io.ErrClosedPipe) {
			t.Fatalf("off=%v: the writer's own answer was not passed on: %v", off, err)
		}
		wrote := started.Load()

		received := kafka.Message{Topic: "orders", Headers: []kafka.Header{{Key: "traceparent",
			Value: []byte("00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01")}}}
		var inside context.Context
		if err := Process(ctx, received, func(ctx context.Context) error { inside = ctx; return failed }); !errors.Is(err, failed) {
			t.Fatalf("off=%v: the handler's error was not passed on: %v", off, err)
		}
		if inside == nil || inside.Value(key{}) != "request" {
			t.Fatalf("off=%v: the handler did not get the caller's context", off)
		}
		processed := started.Load() - wrote
		startCtx, span := StartProcess(ctx, received)
		span.End()

		if !off {
			// Traced: a span per call, the trace in the headers written and the headers read on the way in.
			if wrote != 1 || processed != 1 || started.Load() != 3 || traceparent(messages[0]) == "" {
				t.Fatalf("traced: %d spans, traceparent %q", started.Load(), traceparent(messages[0]))
			}
			if trace.SpanContextFromContext(inside).TraceID().String() != "0af7651916cd43dd8448eb211c80319c" {
				t.Fatal("traced: the message's trace was not continued")
			}
			continue
		}
		if started.Load() != 0 {
			t.Fatalf("switched off: %d spans started", started.Load())
		}
		if len(messages[0].Headers) != 0 {
			t.Fatalf("switched off: headers written: %v", messages[0].Headers)
		}
		// The context is the caller's own: what runs inside stays in the caller's trace.
		if inside != ctx || startCtx != ctx || span.IsRecording() || span.SpanContext().IsValid() {
			t.Fatal("switched off: the context or the span is not passed through")
		}
	}
}
