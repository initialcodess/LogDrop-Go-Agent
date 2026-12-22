package logdropsql

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"io"
	"sync"
	"time"

	"github.com/XSAM/otelsql"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
)

// The number of rows a query returned to the service (db.response.returned_rows): the number only, never the rows.
//
// database/sql reads rows after the driver's query call, when otelsql has already ended the query's span. So the
// connection is wrapped once more, outside otelsql: the span is kept open until the rows are closed, and then ended
// with the time the query call itself finished, so its duration does not change. A result that stays open longer than
// maxOpen (or that is never closed) sends its span without a count.

const returnedRows = attribute.Key("db.response.returned_rows")

// maxOpen is a variable for the tests.
var maxOpen = 30 * time.Second

type pendingKey struct{}

// pending is the span of one query call, between the call and the closing of its rows.
type pending struct {
	mu    sync.Mutex
	span  trace.Span
	ended time.Time
	done  bool
	timer *time.Timer
}

// hold keeps the end of the query's span. It reports false when the span must end right away.
func (p *pending) hold(span trace.Span, ended time.Time) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.done || p.span != nil {
		return false
	}
	p.span, p.ended = span, ended
	return true
}

// finish ends the span, with the row count when it is known (not negative). Only the first call counts.
func (p *pending) finish(rows int64) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.done {
		return
	}
	p.done = true
	if p.timer != nil {
		p.timer.Stop()
	}
	if p.span == nil {
		return
	}
	if rows >= 0 {
		p.span.SetAttributes(returnedRows.Int64(rows))
	}
	p.span.End(trace.WithTimestamp(p.ended))
}

func (p *pending) expireAfter(d time.Duration) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if !p.done {
		p.timer = time.AfterFunc(d, func() { p.finish(-1) })
	}
}

// heldProvider gives otelsql spans whose End waits for the rows when the query call asked for it.
type heldProvider struct{ trace.TracerProvider }
type heldTracer struct{ trace.Tracer }
type heldSpan struct {
	trace.Span
	query *pending
}

func (p heldProvider) Tracer(name string, options ...trace.TracerOption) trace.Tracer {
	return heldTracer{p.TracerProvider.Tracer(name, options...)}
}

func (t heldTracer) Start(ctx context.Context, name string, options ...trace.SpanStartOption) (context.Context, trace.Span) {
	query, _ := ctx.Value(pendingKey{}).(*pending)
	if query == nil {
		return t.Tracer.Start(ctx, name, options...)
	}
	// The driver below sees the real span and no pending query: its own spans are not held.
	ctx, span := t.Tracer.Start(context.WithValue(ctx, pendingKey{}, (*pending)(nil)), name, options...)
	return ctx, heldSpan{Span: span, query: query}
}

func (s heldSpan) End(options ...trace.SpanEndOption) {
	if len(options) > 0 || !s.IsRecording() || !s.query.hold(s.Span, time.Now()) {
		s.Span.End(options...)
	}
}

// counted runs a query call and counts the rows it returns.
func counted(ctx context.Context, call func(context.Context) (driver.Rows, error)) (driver.Rows, error) {
	query := &pending{}
	returned := false
	defer func() {
		if !returned {
			query.finish(-1) // an error or a panic in the driver
		}
	}()
	result, err := call(context.WithValue(ctx, pendingKey{}, query))
	if err != nil || result == nil {
		return result, err
	}
	returned = true
	query.expireAfter(maxOpen)
	return &rows{Rows: result, query: query}, nil
}

// rows counts what database/sql reads. It has the optional interfaces that otelsql's rows always have.
type rows struct {
	driver.Rows
	query *pending
	count int64
	// more: a second result set was read, so there is no single count.
	more bool
}

func (r *rows) Next(dest []driver.Value) error {
	err := r.Rows.Next(dest)
	if err == nil {
		r.count++
	}
	return err
}

func (r *rows) Close() error {
	err := r.Rows.Close()
	count := r.count
	if r.more || count == 0 && len(r.Rows.Columns()) == 0 {
		count = -1 // several results, or a statement without a result set (INSERT, UPDATE)
	}
	r.query.finish(count)
	return err
}

func (r *rows) HasNextResultSet() bool {
	next, ok := r.Rows.(driver.RowsNextResultSet)
	return ok && next.HasNextResultSet()
}

func (r *rows) NextResultSet() error {
	next, ok := r.Rows.(driver.RowsNextResultSet)
	if !ok {
		return io.EOF
	}
	err := next.NextResultSet()
	if err == nil {
		r.more = true
	}
	return err
}

func (r *rows) ColumnTypeDatabaseTypeName(index int) string {
	if v, ok := r.Rows.(driver.RowsColumnTypeDatabaseTypeName); ok {
		return v.ColumnTypeDatabaseTypeName(index)
	}
	return ""
}

func (r *rows) ColumnTypeLength(index int) (int64, bool) {
	if v, ok := r.Rows.(driver.RowsColumnTypeLength); ok {
		return v.ColumnTypeLength(index)
	}
	return 0, false
}

func (r *rows) ColumnTypeNullable(index int) (nullable, ok bool) {
	if v, is := r.Rows.(driver.RowsColumnTypeNullable); is {
		return v.ColumnTypeNullable(index)
	}
	return false, false
}

func (r *rows) ColumnTypePrecisionScale(index int) (precision, scale int64, ok bool) {
	if v, is := r.Rows.(driver.RowsColumnTypePrecisionScale); is {
		return v.ColumnTypePrecisionScale(index)
	}
	return 0, 0, false
}

// tracedConn and tracedStmt are what otelsql's connections and statements always implement, so wrapping them hides
// nothing from database/sql.
type tracedConn interface {
	driver.Conn
	driver.Pinger
	driver.ExecerContext
	driver.QueryerContext
	driver.ConnPrepareContext
	driver.ConnBeginTx
	driver.SessionResetter
	driver.NamedValueChecker
	driver.Validator
	Raw() driver.Conn
}

type tracedStmt interface {
	driver.Stmt
	driver.StmtExecContext
	driver.StmtQueryContext
	driver.NamedValueChecker
}

type conn struct{ tracedConn }
type stmt struct{ tracedStmt }

func (c conn) QueryContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Rows, error) {
	return counted(ctx, func(ctx context.Context) (driver.Rows, error) { return c.tracedConn.QueryContext(ctx, query, args) })
}

func (c conn) PrepareContext(ctx context.Context, query string) (driver.Stmt, error) {
	prepared, err := c.tracedConn.PrepareContext(ctx, query)
	if traced, ok := prepared.(tracedStmt); ok && err == nil {
		return stmt{traced}, nil
	}
	return prepared, err
}

func (s stmt) QueryContext(ctx context.Context, args []driver.NamedValue) (driver.Rows, error) {
	return counted(ctx, func(ctx context.Context) (driver.Rows, error) { return s.tracedStmt.QueryContext(ctx, args) })
}

type connector struct{ driver.Connector }

func (c connector) Connect(ctx context.Context) (driver.Conn, error) {
	opened, err := c.Connector.Connect(ctx)
	if traced, ok := opened.(tracedConn); ok && err == nil {
		return conn{traced}, nil
	}
	return opened, err
}

func (c connector) Close() error {
	if closer, ok := c.Connector.(io.Closer); ok {
		return closer.Close()
	}
	return nil
}

// dsnConnector opens connections of a driver without driver.DriverContext.
type dsnConnector struct {
	dsn    string
	driver driver.Driver
}

func (c dsnConnector) Connect(context.Context) (driver.Conn, error) { return c.driver.Open(c.dsn) }
func (c dsnConnector) Driver() driver.Driver                        { return c.driver }

// open is otelsql.Open with row counting.
func open(driverName, dsn string, options []otelsql.Option) (*sql.DB, error) {
	// Finds the registered driver; no connection is made.
	db, err := sql.Open(driverName, dsn)
	if err != nil {
		return nil, err
	}
	original := db.Driver()
	if err := db.Close(); err != nil {
		return nil, err
	}
	traced := otelsql.WrapDriver(original, options...)
	if _, ok := original.(driver.DriverContext); ok {
		if withContext, ok := traced.(driver.DriverContext); ok {
			c, err := withContext.OpenConnector(dsn)
			if err != nil {
				return nil, err
			}
			return sql.OpenDB(connector{c}), nil
		}
	}
	return sql.OpenDB(connector{dsnConnector{dsn: dsn, driver: traced}}), nil
}

// openDB is otelsql.OpenDB with row counting. otelsql wraps a connector only inside a sql.DB or behind a driver, so the
// connector is handed to it as a driver that knows this one connector.
func openDB(c driver.Connector, options []otelsql.Option) *sql.DB {
	traced := otelsql.WrapDriver(connectorDriver{c}, options...).(driver.DriverContext)
	wrapped, _ := traced.OpenConnector("") // connectorDriver never fails
	return sql.OpenDB(connector{wrapped})
}

type connectorDriver struct{ connector driver.Connector }

func (d connectorDriver) Open(name string) (driver.Conn, error) {
	return d.connector.Driver().Open(name)
}
func (d connectorDriver) OpenConnector(string) (driver.Connector, error) {
	return d.connector, nil
}

func provider() trace.TracerProvider { return heldProvider{otel.GetTracerProvider()} }
