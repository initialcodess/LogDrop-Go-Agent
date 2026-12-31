package logdropamqp

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"

	amqp "github.com/rabbitmq/amqp091-go"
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
	return p.off && name == "logdropamqp"
}

func (t counting) Start(ctx context.Context, name string, options ...trace.SpanStartOption) (context.Context, trace.Span) {
	t.started.Add(1)
	return t.Tracer.Start(ctx, name, options...)
}

type key struct{}

// Publish needs a broker: scripts/integration.sh checks it, traced and switched off.
func TestSwitchedOffTheDeliveryIsProcessedAsItIs(t *testing.T) {
	otel.SetTextMapPropagator(propagation.TraceContext{})
	ctx := context.WithValue(context.Background(), key{}, "consumer")
	delivery := amqp.Delivery{Exchange: "orders", Headers: amqp.Table{
		"traceparent": "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01"}}
	failed := errors.New("handler failed")

	for _, off := range []bool{false, true} {
		var started atomic.Int64
		otel.SetTracerProvider(provider{off: off, started: &started})

		var inside context.Context
		if err := Process(ctx, delivery, func(ctx context.Context) error { inside = ctx; return failed }); !errors.Is(err, failed) {
			t.Fatalf("off=%v: the handler's error was not passed on: %v", off, err)
		}
		if inside == nil || inside.Value(key{}) != "consumer" {
			t.Fatalf("off=%v: the handler did not get the caller's context", off)
		}
		startCtx, span := StartProcess(ctx, delivery)
		span.End()

		if !off {
			if started.Load() != 2 || trace.SpanContextFromContext(inside).TraceID().String() != "0af7651916cd43dd8448eb211c80319c" {
				t.Fatalf("traced: %d spans, trace %s", started.Load(), trace.SpanContextFromContext(inside).TraceID())
			}
			continue
		}
		if started.Load() != 0 {
			t.Fatalf("switched off: %d spans started", started.Load())
		}
		// The context is the caller's own and the headers are not read.
		if inside != ctx || startCtx != ctx || span.IsRecording() || span.SpanContext().IsValid() {
			t.Fatal("switched off: the context or the span is not passed through")
		}
	}
}
