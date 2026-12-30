package workflow

import (
	"context"
	"fmt"
	"testing"
)

func BenchmarkRun(b *testing.B) {
	ctx := context.Background()
	engine := Engine{"noop": func(context.Context, TaskDefinition) error { return nil }}
	for _, shape := range []string{"linear", "branching"} {
		for _, size := range []int{100, 1000, 10000} {
			d := benchmarkDAG(shape, size)
			for i := range d.Tasks {
				d.Tasks[i].Type = "noop"
			}
			g, err := NewGraph(d)
			if err != nil {
				b.Fatal(err)
			}
			name := fmt.Sprintf("%s/%d/", shape, size)
			b.Run(name+"Scheduler", func(b *testing.B) {
				for n := 0; n < b.N; n++ {
					s := newScheduler(g, d, "bench")
					for i := 0; i < size; i++ {
						index, err := s.next()
						if err != nil {
							b.Fatal(err)
						}
						if err := s.complete(index, nil); err != nil {
							b.Fatal(err)
						}
					}
					if s.run.Status != WorkflowSucceeded {
						b.Fatal(s.run.Status)
					}
				}
				b.ReportMetric(float64(size)*float64(b.N)/b.Elapsed().Seconds(), "tasks/s")
			})
			b.Run(name+"Engine", func(b *testing.B) {
				for n := 0; n < b.N; n++ {
					run, err := engine.Run(ctx, "bench", d)
					if err != nil {
						b.Fatal(err)
					}
					if run.Status != WorkflowSucceeded {
						b.Fatal(run.Status)
					}
				}
				b.ReportMetric(float64(size)*float64(b.N)/b.Elapsed().Seconds(), "tasks/s")
			})
		}
	}
}
