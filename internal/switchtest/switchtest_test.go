package switchtest

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/initialcodess/LogDrop-Go-Agent/internal/otlptest"
	"github.com/initialcodess/LogDrop-Go-Agent/logdrop"
	"github.com/initialcodess/LogDrop-Go-Agent/logdropsql"
)

// A client built before Start, like a package variable of a service.
var client = logdrop.HTTPClient()

type fakeDriver struct{}
type fakeConn struct{}
type fakeRows struct{ done bool }

func (fakeDriver) Open(string) (driver.Conn, error)  { return fakeConn{}, nil }
func (fakeConn) Prepare(string) (driver.Stmt, error) { return nil, driver.ErrSkip }
func (fakeConn) Close() error                        { return nil }
func (fakeConn) Begin() (driver.Tx, error)           { return nil, driver.ErrSkip }
func (fakeConn) QueryContext(context.Context, string, []driver.NamedValue) (driver.Rows, error) {
	return &fakeRows{}, nil
}
func (*fakeRows) Columns() []string { return []string{"total"} }
func (*fakeRows) Close() error      { return nil }
func (r *fakeRows) Next(dest []driver.Value) error {
	if r.done {
		return io.EOF
	}
	r.done = true
	dest[0] = int64(42)
	return nil
}

type gateway struct {
	mu    sync.Mutex
	spans []otlptest.Span
}

func (g *gateway) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	body, _ := io.ReadAll(r.Body)
	request, err := otlptest.Decode(body)
	if err != nil || r.URL.Path != "/v1/traces" {
		w.WriteHeader(400)
		return
	}
	g.mu.Lock()
	g.spans = append(g.spans, request.Spans...)
	g.mu.Unlock()
}

func total(t *testing.T, ctx context.Context, db *sql.DB) int {
	t.Helper()
	var n int
	if err := db.QueryRowContext(ctx, "SELECT total FROM orders WHERE id = 7").Scan(&n); err != nil {
		t.Error(err)
	}
	return n
}

func TestSwitchedOffLibrariesRunUntouchedWhileTheRestIsTraced(t *testing.T) {
	g := &gateway{}
	ingest := httptest.NewServer(g)
	defer ingest.Close()
	t.Setenv("LOGDROP_ENDPOINT", ingest.URL)
	t.Setenv("LOGDROP_ALLOW_INSECURE_TRANSPORT", "true")
	t.Setenv("LOGDROP_INGEST_KEY", "ldtk_switch")
	t.Setenv("LOGDROP_SERVICE", "orders")
	t.Setenv("LOGDROP_SCHEDULE_DELAY", "50ms")
	t.Setenv("LOGDROP_DISABLED_INSTRUMENTATIONS", "sql, HTTP-Client")
	sql.Register("switchtest", fakeDriver{})
	// A database opened before Start is wrapped; its tracer starts no spans once the agent runs.
	early, err := logdropsql.Open("switchtest", "postgres://app:secret@db.internal:5432/orders")
	if err != nil {
		t.Fatal(err)
	}
	defer early.Close()
	defer logdrop.Start()()
	if !logdrop.IsAgentAttached() {
		t.Fatal("not attached")
	}
	// Opened after Start it is sql.Open itself: the driver is the application's, not a traced one.
	db, err := logdropsql.Open("switchtest", "postgres://app:secret@db.internal:5432/orders")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if driverType := fmt.Sprintf("%T", db.Driver()); driverType != "switchtest.fakeDriver" {
		t.Fatalf("the database is wrapped: %s", driverType)
	}
	if driverType := fmt.Sprintf("%T", early.Driver()); driverType == "switchtest.fakeDriver" {
		t.Fatalf("the database opened before Start is not the wrapped one this test means: %s", driverType)
	}

	var seen []string
	prices := http.NewServeMux()
	prices.HandleFunc("GET /prices/{sku}", func(w http.ResponseWriter, r *http.Request) {
		seen = append(seen, r.Header.Get("traceparent"))
		_, _ = io.WriteString(w, "12")
	})
	downstream := httptest.NewServer(logdrop.Handler(prices))
	defer downstream.Close()

	later := &http.Client{Transport: logdrop.Transport(nil)}
	var totals, prices200 int
	mux := http.NewServeMux()
	mux.HandleFunc("GET /orders/{id}", func(w http.ResponseWriter, r *http.Request) {
		_ = logdrop.InSpan(r.Context(), "checkout.price", func(ctx context.Context, _ *logdrop.Span) error {
			totals = total(t, ctx, early) + total(t, ctx, db)
			for _, c := range []*http.Client{client, later} {
				request, _ := http.NewRequestWithContext(ctx, "GET", downstream.URL+"/prices/A1", nil)
				response, err := c.Do(request)
				if err != nil {
					return err
				}
				if body, _ := io.ReadAll(response.Body); response.StatusCode == 200 && string(body) == "12" {
					prices200++
				}
				response.Body.Close()
			}
			return nil
		})
	})
	server := httptest.NewServer(logdrop.Handler(mux))
	defer server.Close()
	response, err := http.Get(server.URL + "/orders/7")
	if err != nil {
		t.Fatal(err)
	}
	response.Body.Close()
	if !logdrop.Flush(5 * time.Second) {
		t.Fatalf("flush failed: %+v", logdrop.ExportStatus())
	}

	// The application's calls work as without the agent.
	if totals != 84 || prices200 != 2 || response.StatusCode != 200 {
		t.Fatalf("totals %d, prices %d, status %d", totals, prices200, response.StatusCode)
	}
	// The HTTP client runs untouched: it adds no trace header either.
	if len(seen) != 2 || seen[0] != "" || seen[1] != "" {
		t.Fatalf("traceparent sent by a switched-off client: %q", seen)
	}
	g.mu.Lock()
	spans := g.spans
	g.mu.Unlock()
	byName := map[string][]otlptest.Span{}
	for _, s := range spans {
		byName[s.Name] = append(byName[s.Name], s)
		// kind 3: client spans, which are the database's and the HTTP client's here.
		if s.Kind == 3 {
			t.Errorf("span %q of a switched-off library (scope %s)", s.Name, s.Scope)
		}
	}
	// Incoming requests and custom spans are traced as before: the request, the custom span in it, and the two
	// requests the downstream service received.
	if len(spans) != 4 || len(byName["GET /orders/{id}"]) != 1 || len(byName["checkout.price"]) != 1 || len(byName["GET /prices/{sku}"]) != 2 {
		t.Fatalf("spans %v", byName)
	}
	if byName["checkout.price"][0].ParentSpanID != byName["GET /orders/{id}"][0].SpanID {
		t.Fatal("the custom span is not in the request's trace")
	}
	if s := logdrop.ExportStatus(); s.ExportedSpans != 4 || s.RateLimitedSpans != 0 || s.PausedSpans != 0 || s.QueueDroppedSpans != 0 ||
		s.RefusedSpans != 0 || s.FailedSpans != 0 {
		t.Fatalf("status %+v", s)
	}
}
