package workflow

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	m "github.com/Axel-Vega-Garcia/distributed-workflow-engine/internal/telemetry"
	"github.com/prometheus/client_golang/prometheus/testutil"
)

func TestCommittedMetrics(t *testing.T) {
	val := testutil.ToFloat64
	for _, outcome := range []string{"succeeded", "failed", "canceled"} {
		t.Run(outcome, func(t *testing.T) {
			entered := make(chan struct{})
			release := make(chan struct{})
			mgr := NewManager(Engine{"hold": func(ctx context.Context, _ TaskDefinition) error {
				select {
				case <-entered:
				default:
					close(entered)
				}
				select {
				case <-ctx.Done():
					return ctx.Err()
				case <-release:
				}
				if outcome == "failed" {
					return errors.New("temporary")
				}
				return nil
			}}, 1)
			wc := m.Workflows.WithLabelValues(outcome)
			tc := m.Tasks.WithLabelValues(outcome)
			w0, t0, a0, r0, d0 := val(wc), val(tc), val(m.Active), val(m.Running), val(m.Dispatched)
			retry, exhausted := val(m.Retries), val(m.Exhausted)
			id, err := mgr.Start(Definition{ID: "private-id", Tasks: []TaskDefinition{{ID: "hold", Type: "hold", Retry: RetryPolicy{MaxAttempts: 2, Failures: true, InitialMS: 1}}}})
			if err != nil {
				t.Fatal(err)
			}
			select {
			case <-entered:
			case <-time.After(3 * time.Second):
				t.Fatal("no start")
			}
			if mgr.Ready() || val(m.Active) != a0+1 || val(m.Running) != r0+1 {
				t.Fatal("active gauges")
			}
			handler := m.Handler()
			var wg sync.WaitGroup
			for range 4 {
				wg.Add(1)
				go func() {
					defer wg.Done()
					rec := httptest.NewRecorder()
					handler.ServeHTTP(rec, httptest.NewRequest("GET", "/metrics", nil))
					if rec.Code != 200 || !strings.Contains(rec.Body.String(), "dwe_tasks_running") || strings.Contains(rec.Body.String(), id) {
						t.Error("metrics scrape")
					}
				}()
			}
			if outcome == "canceled" {
				if err := mgr.Cancel(id); err != nil {
					t.Fatal(err)
				}
			}
			close(release)
			wg.Wait()
			deadline := time.Now().Add(3 * time.Second)
			for !mgr.Ready() {
				if time.Now().After(deadline) {
					t.Fatal("not drained")
				}
				time.Sleep(time.Millisecond)
			}
			attempts := 1.0
			if outcome == "failed" {
				attempts = 2
				if val(m.Retries) != retry+1 || val(m.Exhausted) != exhausted+1 {
					t.Fatal("retry counters")
				}
			}
			if val(wc) != w0+1 || val(tc) != t0+1 || val(m.Dispatched) != d0+attempts || val(m.Running) != r0 || val(m.Active) != a0 {
				t.Fatal("terminal metrics")
			}
		})
	}
}

func BenchmarkObservation(b *testing.B) {
	old := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(io.Discard, &slog.HandlerOptions{Level: slog.LevelError})))
	defer slog.SetDefault(old)
	d := Definition{ID: "bench"}
	for i := range 64 {
		d.Tasks = append(d.Tasks, TaskDefinition{ID: fmt.Sprint(i), Type: "noop"})
	}
	g, _ := NewGraph(d)
	e := Engine{"noop": func(context.Context, TaskDefinition) error { return nil }}
	for _, enabled := range []bool{false, true} {
		b.Run(fmt.Sprintf("metrics=%t", enabled), func(b *testing.B) {
			for range b.N {
				s := newScheduler(g, d, "bench")
				if enabled {
					s.startMetrics()
				}
				if err := e.execute(b.Context(), d, s, 1, nil); err != nil {
					b.Fatal(err)
				}
				if enabled {
					s.finishMetrics()
				}
			}
		})
	}
}
