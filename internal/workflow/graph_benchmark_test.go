package workflow

import (
	"fmt"
	"strconv"
	"testing"
)

func benchmarkDAG(shape string, size int) Definition {
	d := Definition{ID: shape, Tasks: make([]TaskDefinition, size)}
	for i := range d.Tasks {
		task := &d.Tasks[i]
		task.ID = strconv.Itoa(i)
		if i == 0 {
			continue
		}
		parent := i - 1
		if shape == "branching" {
			parent = (i - 1) / 2
		}
		task.DependsOn = []string{d.Tasks[parent].ID}
	}
	return d
}

func BenchmarkGraph(b *testing.B) {
	for _, shape := range []string{"linear", "branching"} {
		for _, size := range []int{100, 1000, 10000} {
			d := benchmarkDAG(shape, size)
			g, err := NewGraph(d)
			if err != nil {
				b.Fatal(err)
			}
			name := fmt.Sprintf("%s/%d/", shape, size)
			b.Run(name+"Build", func(b *testing.B) {
				for i := 0; i < b.N; i++ {
					if _, err := buildGraph(d); err != nil {
						b.Fatal(err)
					}
				}
			})
			b.Run(name+"Validate", func(b *testing.B) {
				for i := 0; i < b.N; i++ {
					if _, err := NewGraph(d); err != nil {
						b.Fatal(err)
					}
				}
			})
			b.Run(name+"Sort", func(b *testing.B) {
				for i := 0; i < b.N; i++ {
					if _, err := g.sort(); err != nil {
						b.Fatal(err)
					}
				}
			})
		}
	}
}
