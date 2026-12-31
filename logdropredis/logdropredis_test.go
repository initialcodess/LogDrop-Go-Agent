package logdropredis

import (
	"bufio"
	"context"
	"io"
	"net"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/trace"
	"go.opentelemetry.io/otel/trace/noop"
)

// provider stands in for the LogDrop agent's tracer provider: it counts the spans the client starts and answers for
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
	return p.off && name == "logdropredis"
}

func (t counting) Start(ctx context.Context, name string, options ...trace.SpanStartOption) (context.Context, trace.Span) {
	t.started.Add(1)
	return t.Tracer.Start(ctx, name, options...)
}

// serve answers the few commands of the test in RESP2: SET and GET, and an error for the connection set-up commands.
func serve(t *testing.T) string {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = listener.Close() })
	go func() {
		for {
			conn, err := listener.Accept()
			if err != nil {
				return
			}
			go func() {
				defer conn.Close()
				reader := bufio.NewReader(conn)
				for {
					command, err := readCommand(reader)
					if err != nil {
						return
					}
					reply := "-ERR unknown command\r\n"
					switch strings.ToUpper(command[0]) {
					case "SET":
						reply = "+OK\r\n"
					case "GET":
						reply = "$5\r\nvalue\r\n"
					}
					if _, err := io.WriteString(conn, reply); err != nil {
						return
					}
				}
			}()
		}
	}()
	return listener.Addr().String()
}

func readCommand(reader *bufio.Reader) ([]string, error) {
	line, err := reader.ReadString('\n')
	if err != nil {
		return nil, err
	}
	count, err := strconv.Atoi(strings.TrimSpace(strings.TrimPrefix(line, "*")))
	if err != nil || count < 1 {
		return nil, io.ErrUnexpectedEOF
	}
	command := make([]string, 0, count)
	for i := 0; i < count; i++ {
		if line, err = reader.ReadString('\n'); err != nil {
			return nil, err
		}
		size, err := strconv.Atoi(strings.TrimSpace(strings.TrimPrefix(line, "$")))
		if err != nil {
			return nil, io.ErrUnexpectedEOF
		}
		value := make([]byte, size+2)
		if _, err := io.ReadFull(reader, value); err != nil {
			return nil, err
		}
		command = append(command, string(value[:size]))
	}
	return command, nil
}

func TestSwitchedOffTheClientIsLeftAsItIs(t *testing.T) {
	addr := serve(t)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	for _, off := range []bool{false, true} {
		var started atomic.Int64
		otel.SetTracerProvider(provider{off: off, started: &started})
		client := redis.NewClient(&redis.Options{Addr: addr, Protocol: 2, DisableIdentity: true, MaxRetries: -1})
		if err := Instrument(client); err != nil {
			t.Fatal(err)
		}
		if err := client.Set(ctx, "order:7", "paid", 0).Err(); err != nil {
			t.Fatalf("off=%v: SET: %v", off, err)
		}
		if value, err := client.Get(ctx, "order:7").Result(); err != nil || value != "value" {
			t.Fatalf("off=%v: GET: %q %v", off, value, err)
		}
		_ = client.Close()
		// Traced: one span per command (the connection set-up is left out). Switched off: none, the same answers.
		if want := map[bool]int64{false: 2, true: 0}[off]; started.Load() != want {
			t.Fatalf("off=%v: %d spans started, want %d", off, started.Load(), want)
		}
	}
}
