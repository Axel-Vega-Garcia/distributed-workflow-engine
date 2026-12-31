package postgres

import (
	"runtime"
	"slices"
	"strconv"
	"testing"
	"time"

	"github.com/Axel-Vega-Garcia/distributed-workflow-engine/internal/coordinator"
	"github.com/Axel-Vega-Garcia/distributed-workflow-engine/internal/workflow"
)

// The benchmark runs one workflow at a time with a single scheduling owner.
type measuredStore struct {
	*Store
	writes []time.Duration
}

func (s *measuredStore) Commit(before, after workflow.Execution) error {
	start := time.Now()
	err := s.Store.Commit(before, after)
	s.writes = append(s.writes, time.Since(start))
	return err
}

func workload(ms uint32) workflow.Definition {
	d := workflow.Definition{ID: "independent"}
	kind := "noop"
	if ms != 0 {
		kind = "work"
	}
	for i := range 8 {
		d.Tasks = append(d.Tasks, workflow.TaskDefinition{ID: strconv.Itoa(i), Type: kind, DurationMS: ms})
	}
	return d
}

func percentiles(b *testing.B, name string, samples []time.Duration) {
	slices.Sort(samples)
	for _, p := range []int{50, 95} {
		value := samples[(len(samples)*p+99)/100-1]
		b.ReportMetric(float64(value)/1e3, name+strconv.Itoa(p)+"-us")
	}
}

func BenchmarkPersistence(b *testing.B) {
	for _, ms := range []uint32{0, 20, 250} {
		for _, backend := range []string{"memory", "postgres"} {
			b.Run(strconv.Itoa(int(ms))+"ms/"+backend, func(b *testing.B) {
				var measured *measuredStore
				var store workflow.Store
				if backend == "postgres" {
					measured = &measuredStore{Store: openTest(b, testURL(b))}
					store = measured
				}
				m := local(b, store, coordinator.DemoEngine())
				d := workload(ms)
				var submit time.Duration
				var latency []time.Duration
				b.ResetTimer()
				for range b.N {
					start := time.Now()
					id, err := m.Start(d)
					submit += time.Since(start)
					check(b, err)
					for {
						r, _ := m.Get(id)
						if !r.FinishedAt.IsZero() {
							if r.Status != workflow.WorkflowSucceeded {
								b.Fatal(r)
							}
							for _, task := range r.Tasks {
								latency = append(latency, task.StartedAt.Sub(task.ReadyAt))
							}
							break
						}
						if m.StorageFailed() || time.Since(start) > 10*time.Second {
							b.Fatal("workflow did not finish")
						}
						runtime.Gosched()
					}
				}
				b.StopTimer()
				b.ReportMetric(float64(submit)/1e3/float64(b.N), "submit-us")
				b.ReportMetric(float64(len(latency))/b.Elapsed().Seconds(), "tasks/s")
				percentiles(b, "schedule", latency)
				if measured != nil {
					percentiles(b, "commit", measured.writes)
				}
			})
		}
	}
}

// Include opening connections, checking migrations and restoring the manager.
// Prepare each database and wait for resumed work outside the timed section.
func BenchmarkRecovery(b *testing.B) {
	b.StopTimer()
	for range b.N {
		url := testURL(b)
		s := openTest(b, url)
		seed := local(b, s, coordinator.DemoEngine())
		d := workload(0)
		for range 20 {
			id, err := seed.Start(d)
			check(b, err)
			if terminal(b, seed, id).Status != workflow.WorkflowSucceeded {
				b.Fatal("seed failed")
			}
		}
		check(b, seed.Shutdown(b.Context()))
		for i := range 4 {
			check(b, s.Create(d, d.NewExecution(strconv.Itoa(i), time.Now()), false))
		}
		s.Close()
		b.StartTimer()
		restored, err := Open(url)
		if err != nil {
			b.Fatal(err)
		}
		m := workflow.NewManagerWithWorkers(coordinator.DemoEngine(), 8, 2)
		err = m.Restore(restored)
		b.StopTimer()
		b.Cleanup(restored.Close)
		check(b, err)
		if len(m.List()) != 24 {
			b.Fatal("missing history")
		}
		for i := range 4 {
			if terminal(b, m, strconv.Itoa(i)).Status != workflow.WorkflowSucceeded {
				b.Fatal("recovery failed")
			}
		}
		check(b, m.Shutdown(b.Context()))
		restored.Close()
	}
}
