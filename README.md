# LogDrop Go tracing

Tracing for Go services: the `logdrop` package starts OpenTelemetry Go with LogDrop's pipeline, whose privacy layer
behaves exactly like the LogDrop Java, Node.js, Python and .NET agents (the shared cases in `conformance/privacy` come
from the Java agent, the reference). A Go binary cannot load an agent at run time, so the service adds a few lines:
`logdrop.Start` and one line per traced library. Backend logs are off by default: with `LOGDROP_LOGS_ENABLED=true` and
one `slog.SetDefault(slog.New(logdrop.SlogHandler(slog.Default().Handler())))` line, `log/slog` WARN and higher records
go to LogDrop's `/v1/logs`, masked (rules and cases in `conformance/logs`, shared with the other agents); net/http's
own errors (recovered handler panics) need `http.Server.ErrorLog` set to
`slog.NewLogLogger(slog.Default().With(logdrop.LoggerKey, "net/http").Handler(), slog.LevelError)`. Customer guide:
[docs/quickstart.md](docs/quickstart.md).

| Path | What it is |
|---|---|
| `logdrop` | `Start`, `Flush`, `ExportStatus`, `UpdateIngestCredential`, custom spans, `net/http` server and client, `SlogHandler` (logs) |
| `logdropsql` | `database/sql` (`logdropsql.Open` instead of `sql.Open`) |
| `logdropredis` | go-redis v9 (separate module) |
| `logdropkafka` | segmentio/kafka-go producer and consumer spans (separate module) |
| `logdropamqp` | RabbitMQ amqp091-go publish and process spans (separate module) |
| `internal` | The privacy and export rules, the sampler, processor, queue, retry schedule and OTLP encoder |
| `integration` | Every documented integration against real servers (`scripts/integration.sh`); never released |
| `demo` | A `net/http` demo, the Go counterpart of the other agents' demos |
| `proof` | A disposable kind cluster with the chart's trace injector (settings only for Go), the demo and Redis |
| `conformance` | The privacy cases (`privacy`), backend log cases (`logs`, `python3 -I conformance/logs/reference.py`) and span volume cases (`traces`: `LOGDROP_DISABLED_INSTRUMENTATIONS`, `LOGDROP_MAX_SPANS_PER_SECOND`, a trace 429 with `Retry-After`) shared with the other agents; `SOURCE.json` records the Java agent commit and the hashes of `privacy` and `traces` |

Gin, Echo, gorilla/mux, gRPC and pgx use their own OpenTelemetry instrumentation packages (see the quickstart); the
LogDrop pipeline filters what they record the same way.

## Develop

```sh
go test -race ./...                                   # unit, conformance and end-to-end tests (Go 1.26 or newer)
python3 scripts/conformance.py check                  # shared privacy and span volume cases match the Java agent
scripts/integration.sh                                # PostgreSQL, Redis, Kafka, RabbitMQ in Docker
proof/run.sh ../LogDrop-Devops <output dir>           # kind, the chart's injector, the demo
```

The `go.work` workspace ties the modules together for development; a release is a git tag per module
(`v0.1.0-alpha3`, `logdropredis/v0.1.0-alpha3`, ...). Nothing here is published or deployed by these commands.

## Release (GitHub Actions)

Releases run in GitHub Actions (`.github/workflows/release.yml`, owner decision 2026-12-14). Push a tag on `main` that
equals the version in the code: `v<x.y.z>-alpha<n>` builds the demo image and pushes it to the dev registry only;
`v<x.y.z>` does the same and then publishes (the `logdropamqp/`, `logdropkafka/` and `logdropredis/` tags on the same commit; the tag itself releases the root module). Push a stable tag only after the owner's go. No tests run in
Actions: run them locally before the tag. Secrets live in GitHub (`release-secrets-to-github.sh` in the owner's
`~/Projects/Logdrop` sets them).
