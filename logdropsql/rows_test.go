package logdropsql

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"io"
	"strings"
	"testing"
	"time"

	"go.opentelemetry.io/otel"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
)

// rowsDriver answers "SELECT n" style statements: the words of the statement choose the result.
type rowsDriver struct{}
type rowsConn struct{ fakeConn }
type rowsStmt struct{ query string }
type someRows struct {
	left, sets int
	columns    []string
}

func (rowsDriver) Open(string) (driver.Conn, error)          { return rowsConn{}, nil }
func (rowsConn) Prepare(query string) (driver.Stmt, error)   { return rowsStmt{query}, nil }
func (rowsStmt) Close() error                                { return nil }
func (rowsStmt) NumInput() int                               { return -1 }
func (rowsStmt) Exec([]driver.Value) (driver.Result, error)  { return driver.RowsAffected(9), nil }
func (s rowsStmt) Query([]driver.Value) (driver.Rows, error) { return resultOf(s.query) }
func (rowsConn) ExecContext(context.Context, string, []driver.NamedValue) (driver.Result, error) {
	return driver.RowsAffected(9), nil
}
func (rowsConn) QueryContext(_ context.Context, query string, _ []driver.NamedValue) (driver.Rows, error) {
	if strings.Contains(query, "prepared") {
		return nil, driver.ErrSkip // database/sql prepares it instead
	}
	return resultOf(query)
}

func resultOf(query string) (driver.Rows, error) {
	switch {
	case strings.Contains(query, "fails"):
		return nil, errors.New("no such table")
	case strings.HasPrefix(query, "UPDATE"):
		return &someRows{}, nil
	case strings.Contains(query, "empty"):
		return &someRows{columns: []string{"id"}}, nil
	case strings.Contains(query, "sets"):
		return &someRows{left: 2, sets: 1, columns: []string{"id"}}, nil
	}
	return &someRows{left: 5, columns: []string{"id"}}, nil
}

func (r *someRows) Columns() []string { return r.columns }
func (*someRows) Close() error        { return nil }
func (r *someRows) Next(dest []driver.Value) error {
	if r.left == 0 {
		return io.EOF
	}
	r.left--
	dest[0] = int64(r.left)
	return nil
}
func (r *someRows) HasNextResultSet() bool { return r.sets > 0 }
func (r *someRows) NextResultSet() error {
	if r.sets == 0 {
		return io.EOF
	}
	r.sets, r.left = r.sets-1, 3
	return nil
}

func init() { sql.Register("fakerows", rowsDriver{}) }

func record(t *testing.T) (*sql.DB, *tracetest.SpanRecorder) {
	t.Helper()
	recorder := tracetest.NewSpanRecorder()
	otel.SetTracerProvider(sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(recorder)))
	db, err := Open("fakerows", "x")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	return db, recorder
}

// countOf is the span's row count, or -1 without one.
func countOf(span sdktrace.ReadOnlySpan) int64 {
	for _, a := range span.Attributes() {
		if a.Key == returnedRows {
			return a.Value.AsInt64()
		}
	}
	return -1
}

func last(t *testing.T, recorder *tracetest.SpanRecorder) sdktrace.ReadOnlySpan {
	t.Helper()
	spans := recorder.Ended()
	if len(spans) == 0 {
		t.Fatal("no span ended")
	}
	return spans[len(spans)-1]
}

func TestQuerySpansTellHowManyRowsWereRead(t *testing.T) {
	db, recorder := record(t)
	readAll := func(rows *sql.Rows, err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
		for more := true; more; more = rows.NextResultSet() {
			for rows.Next() {
			}
		}
		_ = rows.Close()
	}
	for query, want := range map[string]int64{
		"SELECT id FROM t": 5, "SELECT id FROM empty": 0, "SELECT prepared": 5, "SELECT sets": -1, "UPDATE t SET id = 1": -1,
	} {
		readAll(db.Query(query))
		if got := countOf(last(t, recorder)); got != want {
			t.Errorf("%s: %d rows, want %d", query, got, want)
		}
	}

	statement, err := db.Prepare("SELECT id FROM t")
	if err != nil {
		t.Fatal(err)
	}
	readAll(statement.Query())
	if got := countOf(last(t, recorder)); got != 5 {
		t.Errorf("prepared statement: %d", got)
	}
	_ = statement.Close()

	var id int
	if err := db.QueryRow("SELECT id FROM t").Scan(&id); err != nil || countOf(last(t, recorder)) != 1 {
		t.Errorf("QueryRow reads one row: %v %d", err, countOf(last(t, recorder)))
	}
	if _, err := db.Exec("UPDATE t SET id = 1"); err != nil || countOf(last(t, recorder)) != -1 {
		t.Errorf("Exec returns no rows: %v", err)
	}
	if _, err := db.Query("SELECT fails"); err == nil || countOf(last(t, recorder)) != -1 || len(last(t, recorder).Events()) == 0 {
		t.Errorf("a failed query ends its span with the error: %v", err)
	}
	if started, ended := len(recorder.Started()), len(recorder.Ended()); started != ended {
		t.Errorf("%d spans started, %d ended", started, ended)
	}
}

func TestTheSpanKeepsTheTimeOfTheQueryNotOfTheReading(t *testing.T) {
	db, recorder := record(t)
	rows, err := db.Query("SELECT id FROM t")
	if err != nil {
		t.Fatal(err)
	}
	if n := len(recorder.Ended()); n != 0 {
		t.Fatalf("%d spans ended while the rows are open", n)
	}
	answered := time.Now()
	time.Sleep(20 * time.Millisecond)
	_ = rows.Close()
	_ = rows.Close()
	if n := len(recorder.Ended()); n != 1 {
		t.Fatalf("%d spans", n)
	}
	if span := last(t, recorder); span.EndTime().After(answered) || countOf(span) != 0 {
		t.Fatalf("ended %v after the query, %d rows", span.EndTime().Sub(answered), countOf(span))
	}
}

func TestRowsLeftOpenDoNotKeepTheSpan(t *testing.T) {
	before := maxOpen
	maxOpen = 10 * time.Millisecond
	t.Cleanup(func() { maxOpen = before })
	db, recorder := record(t)
	rows, err := db.Query("SELECT id FROM t")
	if err != nil {
		t.Fatal(err)
	}
	for deadline := time.Now().Add(5 * time.Second); len(recorder.Ended()) == 0 && time.Now().Before(deadline); {
		time.Sleep(time.Millisecond)
	}
	if countOf(last(t, recorder)) != -1 {
		t.Fatal("a count although the rows are still open")
	}
	_ = rows.Close()
	if n := len(recorder.Ended()); n != 1 {
		t.Fatalf("%d spans", n)
	}
}

type fixedConnector struct{}

func (fixedConnector) Connect(context.Context) (driver.Conn, error) { return rowsConn{}, nil }
func (fixedConnector) Driver() driver.Driver                        { return rowsDriver{} }

func TestOpenDBCountsToo(t *testing.T) {
	_, recorder := record(t)
	db := OpenDB(fixedConnector{}, "pgx", WithServer("db", 5432))
	defer db.Close()
	rows, err := db.Query("SELECT id FROM t")
	if err != nil {
		t.Fatal(err)
	}
	for rows.Next() {
	}
	if got := countOf(last(t, recorder)); got != 5 {
		t.Fatalf("%d rows", got)
	}
}
