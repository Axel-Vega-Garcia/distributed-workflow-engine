package postgres

import (
	"bytes"
	"fmt"
	"strconv"
	"testing"
	"time"

	"github.com/Axel-Vega-Garcia/distributed-workflow-engine/internal/coordinator"
	"github.com/Axel-Vega-Garcia/distributed-workflow-engine/internal/workflow"
	"github.com/jackc/pgx/v5/pgproto3"
	"github.com/prometheus/client_golang/prometheus"
)

// Signal after the terminal commit so polling doesn't dominate short workflows.
type timedJournal struct {
	*Store
	done chan completion
}

type completion struct {
	id  string
	at  time.Time
	err error
}

func (s timedJournal) Commit(before, after workflow.Execution) error {
	err := s.Store.Commit(before, after)
	if err != nil || !after.FinishedAt.IsZero() {
		s.done <- completion{after.ID, time.Now(), err}
	}
	return err
}

type sample struct {
	cpu, rss, txSeconds, txCount float64
}

func snapshot(b *testing.B) sample {
	families, err := prometheus.DefaultGatherer.Gather()
	check(b, err)
	var s sample
	for _, f := range families {
		switch f.GetName() {
		case "process_cpu_seconds_total":
			s.cpu = f.Metric[0].Counter.GetValue()
		case "process_resident_memory_bytes":
			s.rss = f.Metric[0].Gauge.GetValue()
		case "dwe_postgres_transaction_seconds":
			h := f.Metric[0].Histogram
			s.txSeconds = h.GetSampleSum()
			s.txCount = float64(h.GetSampleCount())
		}
	}
	return s
}

func BenchmarkDurable(b *testing.B) {
	for _, c := range []struct {
		name                 string
		tasks, workers, runs int
		delay                uint32
		fork                 bool
	}{
		{"noop", 8, 1, 1, 0, false},
		{"io", 16, 4, 1, 20, false},
		{"fork", 32, 4, 1, 0, true},
		{"parallel", 16, 4, 4, 0, false},
	} {
		b.Run(fmt.Sprintf("%s-%dt-%dw-%dr", c.name, c.tasks, c.workers, c.runs), func(b *testing.B) {
			s := openTest(b, testURL(b))
			journal := timedJournal{s, make(chan completion, c.runs)}
			m := workflow.NewManagerWithWorkers(coordinator.DemoEngine(), c.runs, c.workers)
			check(b, m.Restore(journal))
			d := workflow.Definition{ID: c.name}
			for i := range c.tasks {
				t := workflow.TaskDefinition{ID: strconv.Itoa(i), Type: "noop"}
				if c.delay > 0 {
					t.Type = "work"
					t.DurationMS = c.delay
				}
				if c.fork && i > 0 {
					if i == c.tasks-1 {
						for j := 1; j < i; j++ {
							t.DependsOn = append(t.DependsOn, strconv.Itoa(j))
						}
					} else {
						t.DependsOn = []string{"0"}
					}
				}
				d.Tasks = append(d.Tasks, t)
			}
			var latency []time.Duration
			var duration time.Duration
			wave := func() {
				start := make(map[string]time.Time, c.runs)
				for range c.runs {
					now := time.Now()
					id, err := m.Start(d)
					check(b, err)
					start[id] = now
				}
				deadline := time.NewTimer(15 * time.Second)
				defer deadline.Stop()
				for range c.runs {
					select {
					case end := <-journal.done:
						check(b, end.err)
						r, ok := m.Get(end.id)
						if !ok || r.Status != workflow.WorkflowSucceeded {
							b.Fatal("workflow failed")
						}
						duration += end.at.Sub(start[end.id])
						for _, t := range r.Tasks {
							latency = append(latency, t.AssignedAt.Sub(t.ReadyAt))
						}
					case <-deadline.C:
						b.Fatal("workflow timed out")
					}
				}
			}
			wave()
			// Count server synchronization boundaries on the warmed writer only.
			// Keep protocol tracing completely outside the timed sample.
			var trace bytes.Buffer
			frontend := s.owner.Conn().PgConn().Frontend()
			frontend.Trace(&trace, pgproto3.TracerOptions{SuppressTimestamps: true})
			wave()
			frontend.Untrace()
			syncs := bytes.Count(trace.Bytes(), []byte("ReadyForQuery"))
			latency = nil
			duration = 0
			before := snapshot(b)
			b.ResetTimer()
			for range b.N {
				wave()
			}
			b.StopTimer()
			after := snapshot(b)
			check(b, m.Shutdown(b.Context()))
			tx := after.txCount - before.txCount
			b.ReportMetric(float64(syncs)/float64(c.tasks*c.runs), "sync/task")
			b.ReportMetric(tx/float64(len(latency)), "tx/task")
			b.ReportMetric((after.txSeconds-before.txSeconds)*1e3/tx, "ms/tx")
			b.ReportMetric(duration.Seconds()*1e3/float64(b.N*c.runs), "ms/workflow")
			b.ReportMetric(float64(len(latency))/b.Elapsed().Seconds(), "tasks/s")
			percentiles(b, "schedule", latency)
			if after.rss > 0 {
				b.ReportMetric(after.rss/(1<<20), "MiB-RSS")
				b.ReportMetric(100*(after.cpu-before.cpu)/b.Elapsed().Seconds(), "CPU-percent")
			}
		})
	}
}
