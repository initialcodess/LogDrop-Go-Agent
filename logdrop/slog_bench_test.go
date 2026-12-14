package logdrop

import (
	"context"
	"fmt"
	"log/slog"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/initialcodess/LogDrop-Go-Agent/internal/diag"
	"github.com/initialcodess/LogDrop-Go-Agent/internal/export"
)

type discardSink struct{}

func (discardSink) Send([]byte, string) export.Attempt { return export.Attempt{Status: 200} }
func (discardSink) Close()                             {}

// benchStackErr prints a pkg/errors-style stack with %+v: a net/http handler failure ~40 frames deep.
type benchStackErr struct{ msg, stack string }

func (e *benchStackErr) Error() string { return e.msg }
func (e *benchStackErr) Format(s fmt.State, verb rune) {
	if verb == 'v' && s.Flag('+') {
		fmt.Fprint(s, e.msg+e.stack)
		return
	}
	fmt.Fprint(s, e.msg)
}

var benchStack = func() string {
	frames := []string{
		"github.com/acme/orders/internal/payments.(*Gateway).Charge\n\t/app/internal/payments/gateway.go:%d",
		"github.com/acme/orders/internal/orders.(*Service).Checkout\n\t/app/internal/orders/service.go:%d",
		"github.com/acme/orders/internal/http.(*Handlers).checkout\n\t/app/internal/http/handlers.go:%d",
		"net/http.HandlerFunc.ServeHTTP\n\t/usr/local/go/src/net/http/server.go:%d",
		"github.com/go-chi/chi/v5.(*Mux).routeHTTP\n\t/go/pkg/mod/github.com/go-chi/chi/v5@v5.2.1/mux.go:%d",
		"go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp.(*middleware).serveHTTP\n\t/go/pkg/mod/go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp@v0.72.0/handler.go:%d",
		"net/http.serverHandler.ServeHTTP\n\t/usr/local/go/src/net/http/server.go:%d",
		"net/http.(*conn).serve\n\t/usr/local/go/src/net/http/server.go:%d",
	}
	var b strings.Builder
	for i := range 40 {
		b.WriteString("\n")
		fmt.Fprintf(&b, frames[i%len(frames)], 100+i*7)
	}
	b.WriteString("\nruntime.goexit\n\t/usr/local/go/src/runtime/asm_amd64.s:1700")
	return b.String()
}()

// benchLogger installs a pipeline whose clock moves one second per call when underLimit (every record admitted), or
// stands still with the window already full (every record dropped by the rate limit).
func benchLogger(b *testing.B, underLimit bool) (*slog.Logger, *export.LogPipeline) {
	b.Setenv("LOGDROP_LOGS_ENABLED", "true")
	var now atomic.Int64
	clock := func() time.Duration { return time.Duration(now.Load()) }
	if underLimit {
		clock = func() time.Duration { return time.Duration(now.Add(int64(time.Second))) }
	}
	p := export.NewLogPipeline(discardSink{}, export.FixedKey("ldtk_logs"), diag.New(func(string) {}, nil), "gzip",
		time.Second, time.Hour, nil, export.LogPipelineOptions{Clock: clock})
	logs.Store(p)
	b.Cleanup(func() {
		logs.Store(nil)
		p.Shutdown(time.Second)
	})
	if !underLimit {
		for p.Admit() {
		}
	}
	return slog.New(SlogHandler(slog.DiscardHandler)).With(LoggerKey, "orders.checkout"), p
}

func runLogBench(b *testing.B, underLimit bool, log func(ctx context.Context, logger *slog.Logger, i int)) {
	logger, p := benchLogger(b, underLimit)
	ctx := context.Background()
	b.ReportAllocs()
	b.ResetTimer()
	for i := range b.N {
		log(ctx, logger, i)
		if underLimit && i%1000 == 999 {
			b.StopTimer()
			p.Flush(10 * time.Second)
			b.StartTimer()
		}
	}
}

func warnRecord(ctx context.Context, logger *slog.Logger, i int) {
	logger.WarnContext(ctx, "slow checkout for customer ayse@example.com", "order.id", i, "elapsed_ms", 812)
}

func errorRecord(ctx context.Context, logger *slog.Logger, i int) {
	err := &benchStackErr{msg: "charge card 4111 1111 1111 1111 for ayse@example.com: gateway timeout", stack: benchStack}
	logger.ErrorContext(ctx, "payment failed", "err", err, "order.id", i)
}

func BenchmarkLogWarnKept(b *testing.B)     { runLogBench(b, true, warnRecord) }
func BenchmarkLogWarnDropped(b *testing.B)  { runLogBench(b, false, warnRecord) }
func BenchmarkLogErrorKept(b *testing.B)    { runLogBench(b, true, errorRecord) }
func BenchmarkLogErrorDropped(b *testing.B) { runLogBench(b, false, errorRecord) }
