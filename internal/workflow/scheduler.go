package workflow

import (
	"crypto/rand"
	"fmt"
	"time"
)

// scheduler owns a single run. Graph nodes and execution records both use
// definition order. Only successful completion releases outgoing edges.
type scheduler struct {
	observed      []observation
	changed       []int
	tasks         []TaskDefinition
	delayed       map[int]time.Time
	journal       *journal
	dispatcher    Dispatcher
	graph         *Graph
	run           *Execution
	remaining     []int
	ready         []int
	active, limit int
	cause         error
	terminal      WorkflowStatus
	succeeded     int
}

func newScheduler(g *Graph, d Definition, id string) *scheduler {
	now := time.Now()
	run := d.NewExecution(id, now)
	s := &scheduler{
		graph: g, tasks: d.Tasks,
		run:       &run,
		limit:     1,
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
	s.touch(i)
	s.run.Tasks[i].ReadyAt = time.Now()
	s.run.Tasks[i].Status = TaskReady
	s.ready = append(s.ready, i)
}

// next reserves one slot. Only the scheduling owner calls next and complete.
func (s *scheduler) next() (int, error) {
	if s.run.Status != WorkflowRunning || s.cause != nil || s.active >= s.limit || len(s.ready) == 0 {
		return -1, fmt.Errorf("cannot dispatch task: workflow %s, active %d, ready %d", s.run.Status, s.active, len(s.ready))
	}
	i := s.ready[0]
	s.ready = s.ready[1:]
	s.active++
	s.touch(i)
	if s.dispatcher != nil {
		s.run.Tasks[i].Status = TaskWaiting
	} else {
		s.run.Tasks[i].Status = TaskRunning
		t := &s.run.Tasks[i]
		t.StartedAt = time.Now()
		t.Attempt = Attempt{Number: t.Number + 1, AssignmentID: rand.Text(), AssignedAt: t.StartedAt, Outcome: TaskRunning}
	}
	return i, nil
}

func (s *scheduler) complete(i int, failure error) error {
	status := TaskSucceeded
	if failure != nil {
		status = TaskFailed
	}
	return s.record(i, status, failure)
}

// record consumes one claim. A result arriving during shutdown still gets
// its own outcome, but cannot release work or change the first stop cause.
func (s *scheduler) record(i int, status TaskStatus, failure error) error {
	if s.run.Status != WorkflowRunning || i < 0 || i >= len(s.run.Tasks) {
		return fmt.Errorf("cannot complete task index %d in workflow %s", i, s.run.Status)
	}
	t := &s.run.Tasks[i]
	if t.Status != TaskRunning && t.Status != TaskWaiting && t.Status != TaskAssigned {
		return fmt.Errorf("task %q is not in flight", t.TaskID)
	}
	now := time.Now()
	s.active--
	s.touch(i)
	if t.Status != TaskWaiting && t.Number > 0 {
		if s.endAttempt(i, status, failure, now) {
			return nil
		}
	}
	t.Status = status
	t.FinishedAt = now
	if status == TaskSkipped {
		t.StartedAt = time.Time{}
	}
	if failure != nil {
		t.ErrorMessage = failure.Error()
		if s.cause == nil {
			s.beginStop(fmt.Errorf("task %q: %w", t.TaskID, failure), WorkflowFailed, now)
		}
	}
	if status == TaskSucceeded {
		s.succeeded++
		if s.cause == nil {
			for _, id := range s.graph.nodes[i].dependents {
				j := s.graph.index[id]
				s.remaining[j]--
				if s.remaining[j] == 0 {
					s.enqueue(j)
				}
			}
		}
	}
	s.finish(now)
	return s.cause
}

// stop requests cancellation even if the scheduler is between dispatches.
func (s *scheduler) stop(cause error, canceled bool) error {
	if s.run.Status != WorkflowRunning || cause == nil || s.cause != nil {
		return fmt.Errorf("cannot stop workflow %q in state %s", s.run.ID, s.run.Status)
	}
	terminal := WorkflowFailed
	if canceled {
		terminal = WorkflowCanceled
	}
	now := time.Now()
	s.beginStop(cause, terminal, now)
	s.finish(now)
	return cause
}

func (s *scheduler) beginStop(cause error, terminal WorkflowStatus, now time.Time) {
	s.cause = cause
	s.terminal = terminal
	s.run.ErrorMessage = cause.Error()
	s.ready = nil
	s.delayed = nil
	for i := range s.run.Tasks {
		t := &s.run.Tasks[i]
		if t.Status == TaskPending || t.Status == TaskReady || t.Status == TaskRetryWait {
			t.NextAttemptAt = time.Time{}
			s.touch(i)
			t.Status = TaskSkipped
			t.FinishedAt = now
		}
	}
}

func (s *scheduler) finish(now time.Time) {
	if s.active != 0 {
		return
	}
	if s.cause != nil {
		s.run.Status = s.terminal
	} else if s.succeeded == len(s.run.Tasks) {
		s.run.Status = WorkflowSucceeded
	} else {
		return
	}
	s.run.FinishedAt = now
}
