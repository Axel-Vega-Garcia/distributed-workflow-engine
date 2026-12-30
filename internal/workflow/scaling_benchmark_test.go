package workflow

import (
	"context"
	"fmt"
	"slices"
	"strconv"
	"testing"
	"time"
)

// scalingDefinition is generated once, outside the timed loop. Mixed has
// two wide I/O stages separated by four CPU joins and ends with a final join.
func scalingDefinition(kind string) Definition {
	d := Definition{ID: kind}
	add := func(typ string, deps ...string) string {
		id := strconv.Itoa(len(d.Tasks))
		d.Tasks = append(d.Tasks, TaskDefinition{ID: id, Type: typ, DependsOn: deps})
		return id
	}
	if kind == "mixed" {
		root := add("cpu")
		var leaves []string
		for range 4 {
			var group []string
			for range 4 {
				group = append(group, add("io", root))
			}
			join := add("cpu", group...)
			for range 4 {
				leaves = append(leaves, add("io", join))
			}
		}
		add("cpu", leaves...)
	} else {
		for range map[string]int{"noop": 256, "cpu": 64, "io": 32}[kind] {
			add(kind)
		}
	}
	return d
}

// Deterministic integer work. Its checked result keeps the loop observable.
func cpuWork() uint64 {
	x := uint64(1234567)
	for range 100000 {
		x ^= x << 13
		x ^= x >> 7
		x ^= x << 17
	}
	return x
}

func BenchmarkScaling(b *testing.B) {
	for _, kind := range []string{"noop", "io", "cpu", "mixed"} {
		d := scalingDefinition(kind)
		for _, workers := range []int{1, 2, 4, 8} {
			b.Run(fmt.Sprintf("%s/workers%d", kind, workers), func(b *testing.B) {
				n := len(d.Tasks)
				starts := make([]time.Time, n)
				samples := make([]time.Duration, 0, n*b.N)
				want := cpuWork()
				handler := func(_ context.Context, t TaskDefinition) error {
					start := time.Now()
					i, _ := strconv.Atoi(t.ID)
					starts[i] = start // distinct task IDs, read only after workers have joined
					switch t.Type {
					case "io":
						time.Sleep(3 * time.Millisecond)
					case "cpu":
						if cpuWork() != want {
							return fmt.Errorf("incorrect CPU result")
						}
					}
					return nil
				}
				engine := Engine{"noop": handler, "io": handler, "cpu": handler}
				ctx := context.Background()
				b.ResetTimer()
				for i := 0; i < b.N; i++ {
					run, err := engine.RunWithWorkers(ctx, "bench", d, workers)
					if err != nil || run.Status != WorkflowSucceeded {
						b.Fatalf("run failed: %v", err)
					}
					for j, t := range run.Tasks {
						samples = append(samples, starts[j].Sub(t.ReadyAt))
					}
				}
				b.StopTimer()
				slices.Sort(samples)
				b.ReportMetric(float64(len(samples))/b.Elapsed().Seconds(), "tasks/s")
				b.ReportMetric(float64(samples[(len(samples)*50-1)/100].Nanoseconds()), "p50-ns")
				b.ReportMetric(float64(samples[(len(samples)*95-1)/100].Nanoseconds()), "p95-ns")
			})
		}
	}
}
