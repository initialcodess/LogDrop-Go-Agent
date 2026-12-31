package agent

import (
	"context"
	"strings"

	"github.com/initialcodess/LogDrop-Go-Agent/internal/core"
	"go.opentelemetry.io/otel"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/trace"
	"go.opentelemetry.io/otel/trace/embedded"
	"go.opentelemetry.io/otel/trace/noop"
)

// LOGDROP_DISABLED_INSTRUMENTATIONS (conformance/traces/span-controls.json): the library integrations that create no
// spans. A Go service wires its integrations by hand, so nothing is "not installed": a switched-off integration gets
// a tracer that records nothing, and the LogDrop wrappers (logdropredis, logdropsql, logdropkafka, logdropamqp,
// logdrop.Transport) ask the tracer provider and call the library directly.
const (
	DisabledInstrumentationsEnv = "LOGDROP_DISABLED_INSTRUMENTATIONS"
	MaxDisabledNames            = 64
	MaxDisabledNameLength       = 64
)

// HTTPClient is the name of the outgoing HTTP integration (logdrop.Transport, logdrop.HTTPClient); its group has the
// same name.
const HTTPClient = "http-client"

// otelhttp names server and client spans with one scope.
const httpScope = "go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp"

// Instrumentation is one integration that can be switched off: by its own name or by its group.
type Instrumentation struct {
	// Name is the LogDrop package (logdropredis) or the OpenTelemetry package the service wires (otelgrpc).
	Name string
	// Upstream is the OpenTelemetry package below a LogDrop wrapper, accepted as a name of the integration too.
	Upstream string
	// Group is the name every LogDrop agent accepts for this kind of library.
	Group string
	// Scope is the instrumentation scope of its spans.
	Scope string
	// ClientOnly: only the client spans of the scope belong to it.
	ClientOnly bool
}

// Groups are the group names of the contract, each with the integrations of this agent. The agent has none for
// mongodb, scheduling and graphql: those names are accepted and switch nothing off.
var Groups = []string{"redis", "sql", "mongodb", "http-client", "messaging", "scheduling", "grpc", "graphql"}

// Instrumentations are the integrations the agent's documentation names.
var Instrumentations = []Instrumentation{
	{Name: "logdropredis", Upstream: "redisotel", Group: "redis", Scope: "github.com/redis/go-redis/extra/redisotel"},
	{Name: "logdropsql", Upstream: "otelsql", Group: "sql", Scope: "github.com/XSAM/otelsql"},
	{Name: "otelpgx", Group: "sql", Scope: "github.com/exaring/otelpgx"},
	{Name: HTTPClient, Group: "http-client", Scope: httpScope, ClientOnly: true},
	{Name: "logdropkafka", Group: "messaging", Scope: "github.com/initialcodess/LogDrop-Go-Agent/logdropkafka"},
	{Name: "logdropamqp", Group: "messaging", Scope: "github.com/initialcodess/LogDrop-Go-Agent/logdropamqp"},
	{Name: "otelgrpc", Group: "grpc", Scope: "go.opentelemetry.io/contrib/instrumentation/google.golang.org/grpc/otelgrpc"},
}

// DisabledNames reads the setting: its names trimmed, lowercased, once each, in order; false when the value is
// invalid.
func DisabledNames(value string) ([]string, bool) {
	names := []string{}
	seen := map[string]bool{}
	for _, part := range strings.Split(value, ",") {
		// String#toLowerCase(Locale.ROOT): İ becomes i and a combining dot there, never a character of a name.
		name := strings.ToLower(strings.ReplaceAll(core.Trim(part), "İ", "i\u0307"))
		if name == "" {
			continue
		}
		if !wellFormedName(name) {
			return nil, false
		}
		if !seen[name] {
			seen[name] = true
			names = append(names, name)
		}
	}
	if len(names) > MaxDisabledNames {
		return nil, false
	}
	return names, true
}

func wellFormedName(name string) bool {
	if len(name) > MaxDisabledNameLength {
		return false
	}
	for i := 0; i < len(name); i++ {
		c := name[i]
		alphanumeric := c >= 'a' && c <= 'z' || c >= '0' && c <= '9'
		if !alphanumeric && (i == 0 || c != '.' && c != '_' && c != '-') {
			return false
		}
	}
	return true
}

// Switches are the integrations switched off for this process.
type Switches struct {
	names   map[string]bool
	scopes  map[string]bool
	clients map[string]bool
	// Unknown reports a well-formed name that is neither a group nor an integration of this agent.
	Unknown bool
}

// Resolve expands the names of the setting (DisabledNames) into the integrations they switch off.
func Resolve(names []string) *Switches {
	s := &Switches{names: map[string]bool{}, scopes: map[string]bool{}, clients: map[string]bool{}}
	groups := map[string]bool{}
	for _, group := range Groups {
		groups[group] = true
	}
	for _, name := range names {
		known := groups[name]
		for _, i := range Instrumentations {
			if name != i.Name && name != i.Group && (i.Upstream == "" || name != i.Upstream) {
				continue
			}
			known = true
			s.names[i.Name] = true
			if i.ClientOnly {
				s.clients[i.Scope] = true
			} else {
				s.scopes[i.Scope] = true
			}
		}
		if !known {
			s.Unknown = true
		}
	}
	return s
}

// Any reports that at least one integration is switched off.
func (s *Switches) Any() bool { return len(s.names) > 0 }

// Disabled reports that the integration with this name (Instrumentation.Name) is switched off.
func (s *Switches) Disabled(name string) bool { return s.names[name] }

// tracers is the tracer provider of a process with switched-off integrations: their scopes get a tracer that starts
// no spans (the span in the context stays the parent of what is started below), every other scope the SDK's.
type tracers struct {
	embedded.TracerProvider
	sdk      *sdktrace.TracerProvider
	switches *Switches
}

func (p *tracers) Tracer(name string, options ...trace.TracerOption) trace.Tracer {
	if p.switches.scopes[name] {
		return noop.Tracer{}
	}
	if p.switches.clients[name] {
		return serverSide{p.sdk.Tracer(name, options...)}
	}
	return p.sdk.Tracer(name, options...)
}

// LogDropInstrumentationDisabled is what the LogDrop wrappers ask before they trace a call. The wrappers in their own
// modules (logdropredis, logdropkafka, logdropamqp) cannot import this one: they find this method on OpenTelemetry's
// global tracer provider.
func (p *tracers) LogDropInstrumentationDisabled(name string) bool { return p.switches.Disabled(name) }

// serverSide leaves out the client spans of a scope.
type serverSide struct{ trace.Tracer }

func (t serverSide) Start(ctx context.Context, name string, options ...trace.SpanStartOption) (context.Context, trace.Span) {
	if config := trace.NewSpanStartConfig(options...); config.SpanKind() == trace.SpanKindClient {
		return noop.Tracer{}.Start(ctx, name)
	}
	return t.Tracer.Start(ctx, name, options...)
}

// InstrumentationDisabled reports that the agent running in this process switched the named integration off.
func InstrumentationDisabled(name string) bool {
	provider, ok := otel.GetTracerProvider().(interface{ LogDropInstrumentationDisabled(string) bool })
	return ok && provider.LogDropInstrumentationDisabled(name)
}
