package export

import (
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/initialcodess/LogDrop-Go-Agent/internal/core"
	"github.com/initialcodess/LogDrop-Go-Agent/internal/diag"
	"github.com/initialcodess/LogDrop-Go-Agent/internal/otlptest"
)

// A fake gateway that answers 503 credential_validation_unavailable (Retry-After: 5) for the outage and 200 after it,
// with the real sender and the default timings: 10 records a second. Real time, a few minutes:
//
//	LOGDROP_FAKE_GATEWAY=1 go test -race -run TestFakeGateway503 -v ./internal/export/
func TestFakeGateway503(t *testing.T) {
	if os.Getenv("LOGDROP_FAKE_GATEWAY") == "" {
		t.Skip("set LOGDROP_FAKE_GATEWAY=1 (runs about 3 minutes)")
	}
	for _, c := range []struct {
		name            string
		outage, emitFor time.Duration
	}{{"503-60s", 60 * time.Second, 90 * time.Second}, {"503-150s", 150 * time.Second, 185 * time.Second}} {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			var mu sync.Mutex
			received := map[int]int{}
			refused := map[int]bool{}
			var reported int64
			requests, unavailableAnswers := 0, 0
			start := time.Now()
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				body, _ := io.ReadAll(r.Body)
				request, err := otlptest.DecodeLogs(body)
				mu.Lock()
				defer mu.Unlock()
				requests++
				if err != nil {
					t.Errorf("decode: %v", err)
					w.WriteHeader(400)
					return
				}
				if time.Since(start) < c.outage {
					unavailableAnswers++
					for _, record := range request.Records {
						refused[id(record.Body)] = true
					}
					w.Header().Set("Content-Type", "application/json")
					w.Header().Set("Retry-After", "5")
					w.WriteHeader(503)
					_, _ = w.Write([]byte(`{"error":"credential_validation_unavailable"}`))
					return
				}
				for _, record := range request.Records {
					received[id(record.Body)]++
					if n, ok := record.Attributes["logdrop.dropped_records"].(int64); ok {
						reported += n
					}
				}
				w.WriteHeader(200)
			}))
			defer server.Close()
			sender, err := NewHTTPSender(server.URL+"/v1/logs", "gzip", 10*time.Second, "", "test")
			if err != nil {
				t.Fatal(err)
			}
			p := NewLogPipeline(sender, FixedKey("ldtk_logs"), diag.New(func(line string) { t.Log(line) }, nil), "gzip",
				10*time.Second, 0, []core.SafeAttribute{{Key: "service.name", Value: "gateway-test"}}, LogPipelineOptions{})
			emitted := 0
			tick := time.NewTicker(100 * time.Millisecond)
			for time.Since(start) < c.emitFor {
				<-tick.C
				if p.Admit() {
					p.Add(warn("record #" + strconv.Itoa(emitted)))
				}
				emitted++
			}
			tick.Stop()
			deadline := time.Now().Add(30 * time.Second)
			for p.Pending() > 0 && time.Now().Before(deadline) {
				time.Sleep(100 * time.Millisecond)
			}
			p.Shutdown(10 * time.Second)

			mu.Lock()
			defer mu.Unlock()
			duplicated, missing, firstMissing, lastMissing := 0, 0, -1, -1
			for i := range emitted {
				switch n := received[i]; {
				case n > 1:
					duplicated++
				case n == 0:
					missing++
					if firstMissing < 0 {
						firstMissing = i
					}
					lastMissing = i
					if !refused[i] {
						t.Errorf("record %d lost without a 503", i)
					}
				}
			}
			t.Logf("%s: emitted %d, received %d distinct, duplicated %d, missing %d (#%d..#%d), dropped %d, failed %d, reported by dropped_records %d, requests %d (503: %d)",
				c.name, emitted, len(received), duplicated, missing, firstMissing, lastMissing, p.Dropped(), p.Failed(),
				reported, requests, unavailableAnswers)
			if duplicated != 0 || p.Dropped() != int64(missing) || reported != p.Dropped() || p.Pending() != 0 {
				t.Fatalf("duplicated %d missing %d dropped %d reported %d", duplicated, missing, p.Dropped(), reported)
			}
			if c.outage < LogHoldLimit && missing != 0 {
				t.Fatalf("%d records lost in an outage shorter than 2 minutes", missing)
			}
			if c.outage > LogHoldLimit && (missing == 0 || firstMissing != 0 || lastMissing != missing-1) {
				t.Fatalf("the given-up round should be the first records: missing %d (#%d..#%d)", missing, firstMissing, lastMissing)
			}
		})
	}
}

func id(body string) int {
	n, err := strconv.Atoi(body[strings.LastIndex(body, "#")+1:])
	if err != nil {
		return -1
	}
	return n
}
