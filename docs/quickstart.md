# Trace Go services with LogDrop (draft quickstart)

> **Draft for the panel guide.** Nothing is published yet: the module is tagged with the first release. Every value in
> angle brackets comes from the panel. The structure follows the other languages' quickstarts.

LogDrop traces Go services with the LogDrop Go package. A Go binary cannot load an agent at run time, so the service
adds the package, starts it in `main` and wraps the libraries it uses, one line each. On Kubernetes, one pod
annotation then gives it its settings; elsewhere you set them as environment variables. You get distributed traces,
service and endpoint health (APM) and the dependency map in the LogDrop panel, also across Java, Node.js, Python, .NET
and Go services in one trace.

The package is OpenTelemetry Go with LogDrop's pipeline, which removes the same data as the other LogDrop agents before
anything leaves the service.

## Before you start

- A LogDrop project with tracing enabled and a **traces ingest key** (panel: project settings, ingest keys).
- **Go 1.26 or newer.**
- On Kubernetes: Kubernetes 1.28 or newer and Helm 3.8 or newer.

## 1. Add the package and start it

```bash
go get github.com/initialcodess/LogDrop-Go-Agent@v0.1.0-alpha3
```

```go
import "github.com/initialcodess/LogDrop-Go-Agent/logdrop"

func main() {
	defer logdrop.Start()()                      // reads LOGDROP_*; sends what is left when main returns
	mux := http.NewServeMux()
	mux.HandleFunc("GET /orders/{id}", getOrder)
	http.ListenAndServe(":8080", logdrop.Handler(mux))
}
```

Without the settings the service runs untraced, with one line on standard error; no call of the package fails it.

## 2. Wrap the libraries you use (one line each)

| Library | Line |
|---|---|
| `net/http` server (ServeMux) | `logdrop.Handler(mux)` |
| chi | `router.Use(logdrop.Middleware(logdrop.RouteFrom(func(r *http.Request) string { return chi.RouteContext(r.Context()).RoutePattern() })))` |
| Gin | `router.Use(otelgin.Middleware("orders"))` (`go.opentelemetry.io/contrib/instrumentation/github.com/gin-gonic/gin/otelgin`) |
| Echo v4 / v5 | `e.Use(echootel.NewMiddleware("orders"))` (`github.com/labstack/echo-otel/v4` or `/v5`) |
| gorilla/mux | `router.Use(otelmux.Middleware("orders"))` (`go.opentelemetry.io/contrib/instrumentation/github.com/gorilla/mux/otelmux`) |
| Outgoing HTTP | `client := logdrop.HTTPClient()` or `Transport: logdrop.Transport(nil)` |
| gRPC | server `grpc.NewServer(grpc.StatsHandler(otelgrpc.NewServerHandler()))`, client `grpc.WithStatsHandler(otelgrpc.NewClientHandler())` |
| `database/sql` | `logdropsql.Open("pgx", dsn)` instead of `sql.Open` |
| pgx | `config.ConnConfig.Tracer = otelpgx.NewTracer()` (`github.com/exaring/otelpgx`; queries inside a request or custom span) |
| go-redis v9 | `logdropredis.Instrument(rdb)` |
| Kafka (segmentio/kafka-go) | `logdropkafka.WriteMessages(ctx, writer, msgs...)` and `logdropkafka.Process(ctx, msg, handle)` |
| RabbitMQ (amqp091-go) | `logdropamqp.Publish(ctx, ch, exchange, key, false, false, msg)` and `logdropamqp.Process(ctx, delivery, handle)` |

Pass the request's `context.Context` on to the calls you make, so they join the request's trace.

## 3. Kubernetes: one annotation gives the settings

Store the key in the namespace and install the LogDrop chart with tracing on (the same as for the other languages,
chart `0.1.1-alpha13` or newer), then:

```yaml
spec:
  template:
    metadata:
      labels:
        logdrop.io/trace: go
      annotations:
        logdrop.io/trace: go
        logdrop.io/service: orders            # optional; default: app.kubernetes.io/name, then the workload name
```

The injector mounts the key file and sets the `LOGDROP_*` settings and the pod's identity; no init container, no agent
image. `kubectl -n <namespace> get pod <pod> -o jsonpath='{.metadata.annotations.logdrop\.io/trace-status}'` shows
`injected`, and the service log shows:

```
[logdrop-agent] INFO LogDrop Go agent 0.1.0-alpha3 is tracing service "orders" (environment "production") to otel.logdrop.io.
```

## 3b. Outside Kubernetes

```bash
export LOGDROP_ENDPOINT=https://otel.logdrop.io
export LOGDROP_INGEST_KEY_FILE=/etc/logdrop/trace-ingest-key      # a file with the key (preferred)
export LOGDROP_SERVICE=orders
export LOGDROP_ENVIRONMENT=production
./orders
```

## Custom spans

```go
ctx, span := logdrop.StartSpan(ctx, "checkout.price")
defer span.End()
span.Attribute("order.type", "delivery")      // custom keys need LOGDROP_ALLOWED_ATTRIBUTE_KEYS=order.type

err := logdrop.InSpan(ctx, "checkout.pay", func(ctx context.Context, span *logdrop.Span) error {
	return payments.Pay(ctx, order)           // an error is recorded with its type only
})
```

`logdrop.Flush(timeout)`, `ExportStatus()` and `UpdateIngestCredential(key)` are available too.

## What LogDrop records

The same as the other LogDrop agents: route templates, methods, status codes, error types (`*fs.PathError`), database
systems and value-free SQL templates, Redis command names, messaging systems and destinations, service, release,
environment and the pod and cluster identity. Never request or response headers, cookies, query strings, SQL values,
Redis keys or values, message bodies, error messages or stack traces. Kubernetes liveness and readiness probes are not
traced. Without the logs switch below the package sends traces only.

## Logs (off by default)

The package can also send the service's `log/slog` warnings and errors to LogDrop, for backend log anomalies (counts of
log patterns and a few masked samples; LogDrop does not store your raw logs). Turn it on with one setting and one line:

```bash
export LOGDROP_LOGS_ENABLED=true      # exactly true (any case); anything else or unset = off
```

```go
defer logdrop.Start()()
slog.SetDefault(slog.New(logdrop.SlogHandler(slog.Default().Handler())))   // local logging stays as it was
```

Go's HTTP server does not write its own errors through `slog`: a handler panic is recovered and logged as
`http: panic serving <client>: <value>` with the stack to `http.Server.ErrorLog`, else to the `log` package, which
`slog.SetDefault` turns into `INFO` records (not sent). To send them to LogDrop as `ERROR`, set `ErrorLog` after the
`slog.SetDefault` line:

```go
server := &http.Server{
	Addr:    ":8080",
	Handler: logdrop.Handler(mux),
	// net/http's own errors (recovered panics, TLS handshake failures) as ERROR records with the logger name net/http
	ErrorLog: slog.NewLogLogger(slog.Default().With(logdrop.LoggerKey, "net/http").Handler(), slog.LevelError),
}
```

The panic value and the stack are in the message (masked like any message); these records carry no trace ID, because
the server logs them without the request's context.

- Off (the default), `SlogHandler` returns your handler itself: nothing is added, no request is made.
- Only `WARN`, `ERROR` and higher records (`slog.LevelError+4` and up count as fatal) are sent; every record still goes
  to your own handler unchanged. To combine handlers yourself, `logdrop.NewSlogHandler()` is the LogDrop side alone.
- Sent per record: the message, level, time, the logger name (`slog.With(logdrop.LoggerKey, "payments")`, else
  `log/slog`), the trace and span ID when logged with a context inside a span (`slog.ErrorContext(ctx, ...)`), the
  attributes (groups flattened with dots: `http.method`) and, from an attribute `err` or `error` holding an `error`,
  `exception.type` (its Go type), `exception.message` and `exception.stacktrace` (only when the error prints one with
  `%+v`). Same endpoint host (`/v1/logs`), ingest key and service identity as the traces.
- Masked in the service before sending: JWTs, `Bearer`/`Basic` credentials, values of `password`, `secret`, `token`,
  `api_key`, `authorization`, e-mail addresses, IPv4 addresses, card-like numbers and Turkish mobile numbers; an
  attribute whose key contains password, secret, token, api key, authorization, cookie or credential is sent as
  `<secret>`.
- Limits: message 8 KB, stack trace 16 KB, exception message and attribute values 1 KB (cut with `…(truncated)`), 32
  attributes per record, 200 records per second per process (the next record sent carries `logdrop.dropped_records`).
  The limit is checked first, so a record over it costs almost nothing. Records wait in memory only (at most 2,048)
  and are never written to disk; logging never waits for LogDrop. They are sent every 5 seconds (and when the service
  stops), in at most 4 requests of at most 1 MB (1,000,000 bytes) before compression each; records beyond those 4 are dropped.
- When LogDrop answers `429` (storage or rate limit) the package stops sending logs for `Retry-After` (60 s by default,
  at most 1 hour); when logs are not enabled for the project (`403 logs-disabled`) it stops for 10 minutes. Records
  meanwhile are dropped. When LogDrop is restarting for a moment (`503` with `credential_validation_unavailable`) the
  records are kept in the same in-memory queue and sent again after `Retry-After` (5 s by default), then 5, 10, 20 and
  40 s; nothing else is sent meanwhile, and after 2 minutes they are dropped. A request that fails (no answer after the
  usual retries, or another error status) is dropped too. Every dropped record counts in `logdrop.dropped_records` on the next record sent. Traces are never affected.
  `logdrop.ExportStatus()` counts exported, dropped, failed (also in dropped) and pending log records.

## Span volume

A job that makes thousands of database or cache calls in one go (a bulk import, a scheduled sync) produces one span
per call. Two settings keep that from flooding your project:

| Setting | What it does |
|---|---|
| `LOGDROP_DISABLED_INSTRUMENTATIONS` | Comma-separated libraries the package does not trace |
| `LOGDROP_MAX_SPANS_PER_SECOND` | Most spans the process starts per second (default `100`, `0` is no limit) |

- **Switch a library off:** `LOGDROP_DISABLED_INSTRUMENTATIONS=redis,sql` makes the wrappers of those libraries call
  the library as if it were not wrapped: no spans, and no code change. The group names are the same in every LogDrop
  agent: `redis`, `sql`, `mongodb`, `http-client`, `messaging`, `scheduling`, `grpc`, `graphql`. In Go they stand for:

  | Group | Switches off |
  |---|---|
  | `redis` | `logdropredis` (go-redis) |
  | `sql` | `logdropsql` (`database/sql`) and `otelpgx` (pgx) |
  | `http-client` | `logdrop.HTTPClient()` and `logdrop.Transport` |
  | `messaging` | `logdropkafka` and `logdropamqp` |
  | `grpc` | `otelgrpc`, client and server |
  | `mongodb`, `scheduling`, `graphql` | Nothing in Go; accepted, so one value works for services in several languages |

  To switch off one of them only, use its package name: `logdropredis`, `logdropsql`, `otelpgx`, `logdropkafka`,
  `logdropamqp` or `otelgrpc` (`redisotel` and `otelsql`, the packages below the first two, work too). Any other name
  is ignored, with one warning. Incoming HTTP requests and custom spans stay traced. A switched-off HTTP client or
  messaging wrapper no longer passes the trace on, so the service or consumer it reaches starts a trace of its own.
- **Span rate limit:** the process starts at most `LOGDROP_MAX_SPANS_PER_SECOND` spans per second (default `100`),
  with a burst of 60 seconds' worth (6,000 by default) so a short peak passes whole. Spans over the limit are not
  recorded; your application is not slowed down. `0` removes the limit.

When LogDrop itself answers that a project sends too much (HTTP 429), the package waits as long as the answer asks
(`Retry-After`) and sends the same batch again. If that is longer than a batch may wait, tracing pauses for that
time: no span is recorded or sent, and it resumes by itself.

Everything the package drops is counted in `logdrop.ExportStatus()`: `RateLimitedSpans`, `PausedSpans`,
`QueueDroppedSpans` (export queue full) and `RefusedSpans` (active span limit).

## Troubleshooting

| You see | Do this |
|---|---|
| `LogDrop tracing is disabled: LOGDROP_ENDPOINT is not set.` | On Kubernetes: the pod lacks the annotation, or the chart is older than `0.1.1-alpha13` |
| `LogDrop tracing is disabled: the application sets its own OpenTelemetry tracer provider.` | The service sets up OpenTelemetry itself; remove that, or do not use the LogDrop package |
| `LogDrop ingest key is not available` | The Secret `logdrop-trace-ingest-key` is missing in that namespace |
| `LogDrop rejected the ingest key (HTTP 401)` | The key is revoked, expired or not a traces key |
| `LogDrop is not reachable` | Egress to the traces endpoint is blocked (network policy, proxy, DNS) |
| `LogDrop span rate limit reached (LOGDROP_MAX_SPANS_PER_SECOND)` | The process starts more spans than the limit (default 100 per second, burst 6,000). Switch the noisy library off with `LOGDROP_DISABLED_INSTRUMENTATIONS`, or raise the limit |
| `LogDrop rate-limited trace export (HTTP 429). Tracing is paused for N s.` | The project sends more spans than LogDrop accepts for it. Tracing resumes by itself after the pause; lower the volume as above |
| `LogDrop export queue is full. Spans are being dropped.` | Spans end faster than they can be sent (LogDrop unreachable for a long time, or a very large burst). Counted in `ExportStatus().QueueDroppedSpans` |
| `LogDrop is unavailable for a moment (HTTP 503). Log records are kept …` | LogDrop is restarting; nothing to do unless `… The kept log records were dropped.` follows (over 2 minutes) |
| `LogDrop does not accept logs for this project (HTTP 403 logs-disabled)` | Log collection is off for the project or its package; the package retries after 10 minutes |
| No log records arrive | `LOGDROP_LOGS_ENABLED` is not `true`, the `slog.SetDefault` line is missing, or the service logs below `WARN` |
| A library's calls are missing | That library is not wrapped (step 2), the call does not get the request's `ctx`, or the library is named in `LOGDROP_DISABLED_INSTRUMENTATIONS` |
