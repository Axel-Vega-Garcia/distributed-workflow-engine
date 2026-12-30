package workflow

import (
	"fmt"
	"time"
)

// scheduler owns a single run. Graph nodes and execution records both use
// definition order. Only successful completion releases outgoing edges.
type scheduler struct {
	graph     *Graph
	run       *Execution
	remaining []int
	ready     []int
	active    int // -1 between tasks
	succeeded int
}

func newScheduler(g *Graph, d Definition, id string) *scheduler {
	now := time.Now()
	run := d.NewExecution(id, now)
	s := &scheduler{
		graph:     g,
		run:       &run,
		active:    -1,
		remaining: make([]int, len(g.nodes)),
		ready:     make([]int, 0, len(g.nodes)),
	}
	s.run.Status = WorkflowRunning
	s.run.StartedAt = now
	for i, n := range g.nodes {
		s.remaining[i] = len(n.dependencies)
		if s.remaining[i] == 0 {
			s.enqueue(i)
		}
	}
	return s
}

func (s *scheduler) enqueue(i int) {
	s.run.Tasks[i].Status = TaskReady
	s.ready = append(s.ready, i)
}

// next claims exactly one task until it is completed or canceled.
func (s *scheduler) next() (int, error) {
	if s.run.Status != WorkflowRunning || s.active != -1 || len(s.ready) == 0 {
		return -1, fmt.Errorf("cannot dispatch task: workflow %s, active index %d, ready count %d", s.run.Status, s.active, len(s.ready))
	}
	i := s.ready[0]
	s.ready = s.ready[1:]
	s.active = i
	s.run.Tasks[i].Status = TaskRunning
	s.run.Tasks[i].StartedAt = time.Now()
	return i, nil
}

func (s *scheduler) complete(i int, failure error) error {
	if s.run.Status != WorkflowRunning || i < 0 || i != s.active {
		return fmt.Errorf("cannot complete task index %d: workflow %s, active index %d", i, s.run.Status, s.active)
	}
	if failure != nil {
		return s.stop(failure, false)
	}
	now := time.Now()
	s.run.Tasks[i].Status = TaskSucceeded
	s.run.Tasks[i].FinishedAt = now
	s.active = -1
	s.succeeded++
	for _, id := range s.graph.nodes[i].dependents {
		j := s.graph.index[id]
		s.remaining[j]--
		if s.remaining[j] == 0 {
			s.enqueue(j)
		}
	}
	if s.succeeded == len(s.run.Tasks) {
		s.run.Status = WorkflowSucceeded
		s.run.FinishedAt = now
	}
	return nil
}

// stop terminates an active handler or cancels between dispatches.
func (s *scheduler) stop(cause error, canceled bool) error {
	if s.run.Status != WorkflowRunning || cause == nil || (!canceled && s.active < 0) {
		return fmt.Errorf("cannot stop workflow %q in state %s", s.run.ID, s.run.Status)
	}
	now := time.Now()
	s.run.Status = WorkflowFailed
	if canceled {
		s.run.Status = WorkflowCanceled
	}
	if s.active >= 0 {
		t := &s.run.Tasks[s.active]
		t.Status = TaskFailed
		if canceled {
			t.Status = TaskCanceled
		}
		t.ErrorMessage = cause.Error()
		t.FinishedAt = now
		cause = fmt.Errorf("task %q: %w", t.TaskID, cause)
	}
	for i := range s.run.Tasks {
		t := &s.run.Tasks[i]
		if t.Status == TaskPending || t.Status == TaskReady {
			t.Status = TaskSkipped
			t.FinishedAt = now
		}
	}
	s.active = -1
	s.ready = nil
	s.run.ErrorMessage = cause.Error()
	s.run.FinishedAt = now
	return cause
}
