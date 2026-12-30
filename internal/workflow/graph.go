package workflow

import (
	"fmt"
	"slices"
	"strings"
)

// Graph is a validated snapshot of task relationships. It holds no run state.
type Graph struct {
	index map[string]int
	nodes []node
	roots []string
	order []string
}

type node struct {
	id           string
	dependencies []string
	dependents   []string
}

// NewGraph returns nil on any validation failure, including a cycle.
func NewGraph(d Definition) (*Graph, error) {
	g, err := buildGraph(d)
	if err != nil {
		return nil, err
	}
	g.order, err = g.sort()
	if err != nil {
		return nil, err
	}
	return g, nil
}

// buildGraph checks local constraints. Only NewGraph checks acyclicity.
func buildGraph(d Definition) (*Graph, error) {
	if strings.TrimSpace(d.ID) == "" {
		return nil, fmt.Errorf("empty workflow ID")
	}
	if len(d.Tasks) == 0 {
		return nil, fmt.Errorf("workflow %q has no tasks", d.ID)
	}
	g := &Graph{index: make(map[string]int, len(d.Tasks)), nodes: make([]node, len(d.Tasks))}
	// Index all IDs first so a prerequisite can be declared after its dependent.
	for i, task := range d.Tasks {
		if strings.TrimSpace(task.ID) == "" {
			return nil, fmt.Errorf("task at index %d has empty task ID", i)
		}
		if _, ok := g.index[task.ID]; ok {
			return nil, fmt.Errorf("duplicate task ID %q", task.ID)
		}
		g.index[task.ID] = i
		g.nodes[i].id = task.ID
	}
	for i, task := range d.Tasks {
		if len(task.DependsOn) == 0 {
			g.roots = append(g.roots, task.ID)
		}
		seen := make(map[string]bool, len(task.DependsOn))
		for _, dep := range task.DependsOn {
			j, ok := g.index[dep]
			switch {
			case !ok:
				return nil, fmt.Errorf("task %q has unknown dependency %q", task.ID, dep)
			case j == i:
				return nil, fmt.Errorf("task %q depends on itself", task.ID)
			case seen[dep]:
				return nil, fmt.Errorf("task %q has duplicate dependency %q", task.ID, dep)
			}
			seen[dep] = true
			g.nodes[j].dependents = append(g.nodes[j].dependents, task.ID)
		}
		g.nodes[i].dependencies = slices.Clone(task.DependsOn)
	}
	return g, nil
}

// sort runs Kahn's algorithm. The output doubles as a FIFO queue. Both roots
// and dependents follow declaration order, so ties never depend on map iteration.
func (g *Graph) sort() ([]string, error) {
	remaining := make([]int, len(g.nodes))
	for i, n := range g.nodes {
		remaining[i] = len(n.dependencies)
	}
	order := make([]string, 0, len(g.nodes))
	order = append(order, g.roots...)
	for head := 0; head < len(order); head++ {
		for _, id := range g.nodes[g.index[order[head]]].dependents {
			i := g.index[id]
			remaining[i]--
			if remaining[i] == 0 {
				order = append(order, id)
			}
		}
	}
	if len(order) != len(g.nodes) {
		var blocked []string
		for i, count := range remaining {
			if count > 0 {
				blocked = append(blocked, g.nodes[i].id)
			}
		}
		return nil, fmt.Errorf("dependency cycle blocks tasks %q", blocked)
	}
	return order, nil
}

// Roots returns task IDs without prerequisites in declaration order.
func (g *Graph) Roots() []string { return slices.Clone(g.roots) }

// Dependencies returns direct prerequisites and whether the task exists.
func (g *Graph) Dependencies(id string) ([]string, bool) {
	i, ok := g.index[id]
	if !ok {
		return nil, false
	}
	return slices.Clone(g.nodes[i].dependencies), true
}

// Dependents returns direct successors and whether the task exists.
func (g *Graph) Dependents(id string) ([]string, bool) {
	i, ok := g.index[id]
	if !ok {
		return nil, false
	}
	return slices.Clone(g.nodes[i].dependents), true
}

// TopologicalOrder returns a copy of the order computed during validation.
func (g *Graph) TopologicalOrder() []string { return slices.Clone(g.order) }
