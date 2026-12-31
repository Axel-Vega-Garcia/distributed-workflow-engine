package workflow

import (
	"context"
	"errors"
	"fmt"
	"github.com/Axel-Vega-Garcia/distributed-workflow-engine/internal/telemetry"
	"log/slog"
	"slices"
	"time"
)

// Store commits a whole scheduling decision, including any newly ready tasks.
// Implementations must reject changes against a stale revision. Commit borrows
// both task slices for the duration of the call and must not retain them.
type Store interface {
	Create(Definition, Execution, bool) error
	Commit(before, after Execution) error
	Load() ([]StoredRun, error)
}

type StoredRun struct {
	Definition  Definition
	Run         Execution
	Distributed bool
}

var ErrStorage = errors.New("durable storage unavailable; restart coordinator after repair")

// A journal is used only under the execution lock. The scheduler stages
// changes privately; the next dispatch and snapshot both wait for Commit.
type journal struct {
	manager   *Manager
	committed Execution
}

func copyRun(run Execution) Execution {
	run.Tasks = slices.Clone(run.Tasks)
	return run
}

func (m *Manager) fail(err error) error {
	if m.failed.CompareAndSwap(false, true) {
		slog.Error("storage failure, halting dispatch", "type", fmt.Sprintf("%T", err))
		m.halt()
	}
	return ErrStorage
}

func (m *Manager) StorageFailed() bool { return m.failed.Load() }

func (j *journal) save(run *Execution) error {
	m := j.manager
	if m.StorageFailed() {
		*run = copyRun(j.committed)
		return ErrStorage
	}
	run.Revision = j.committed.Revision + 1
	if err := m.store.Commit(j.committed, *run); err != nil {
		*run = copyRun(j.committed)
		if errors.Is(err, ErrLeaseExpired) {
			return err
		}
		return m.fail(err)
	}
	// A run's task set is fixed. Keep the rollback buffer private and update
	// it only after a successful commit, including database-stamped leases.
	tasks := j.committed.Tasks
	copy(tasks, run.Tasks)
	j.committed = *run
	j.committed.Tasks = tasks
	return nil
}

func (s *scheduler) persist() error {
	if s.journal != nil {
		if err := s.journal.save(s.run); err != nil {
			s.changed = nil
			return err
		}
	}
	s.observe()
	return nil
}

// Restore attaches an exclusively owned store before the manager serves
// requests. Reconcile every unfinished run before launching any work.
func (m *Manager) Restore(store Store) (failure error) {
	start := time.Now()
	defer func() { observeRestore(start, failure) }()
	if m.store != nil || len(m.records) != 0 {
		return errors.New("restore requires a fresh manager")
	}
	records, err := store.Load()
	if err != nil {
		telemetry.Errors.Inc()
		return err
	}
	// Check the entire history before reconciliation can revoke a claim or
	// advance a revision. Completed runs are readable in either mode.
	for i := range records {
		rec := &records[i]
		if (rec.Run.Status == WorkflowRunning || rec.Run.Status == WorkflowPending) && rec.Distributed != (m.dispatcher != nil) {
			return fmt.Errorf("execution %s requires its original execution mode", rec.Run.ID)
		}
	}
	m.store = store
	m.root, m.halt = context.WithCancel(context.Background())
	type plan struct {
		d Definition
		s *scheduler
		r *managedRun
	}
	var plans []plan
	for _, rec := range records {
		run := rec.Run
		r := &managedRun{run: &run}
		m.records[run.ID] = r
		m.order = append(m.order, r)
		if run.Status != WorkflowRunning && run.Status != WorkflowPending {
			continue
		}
		g, err := m.validate(rec.Definition)
		if err != nil {
			return fmt.Errorf("execution %s: %w", run.ID, err)
		}
		r.journal = &journal{manager: m, committed: copyRun(run)}
		s := resume(g, &run, rec.Definition.Tasks)
		s.journal = r.journal
		var prior Execution
		if run.Status != WorkflowRunning {
			// Terminal reconciliation needs the pre-commit observations.
			prior = copyRun(r.journal.committed)
		}
		if err := s.persist(); err != nil {
			return err
		}
		if run.Status != WorkflowRunning {
			s.observeReconciled(prior)
			continue
		}
		plans = append(plans, plan{rec.Definition, s, r})
	}
	if len(plans) > m.limit {
		return fmt.Errorf("recovery requires -max-workflows of at least %d", len(plans))
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, p := range plans {
		telemetry.Resumed.Inc()
		m.launch(p.d, p.s, p.r)
	}
	return nil
}

// Assigned and running tasks crossed the side-effect boundary. Waiting tasks
// have no committed assignment and can safely reenter the ready queue.
func resume(g *Graph, run *Execution, tasks []TaskDefinition) *scheduler {
	now := time.Now()
	s := &scheduler{tasks: tasks, graph: g, run: run, remaining: make([]int, len(g.nodes))}
	// One unsafe sibling forces the whole run to stop. Revoke all claims
	// in that case, including otherwise retryable siblings.
	uncertain := false
	for i, t := range run.Tasks {
		switch t.Status {
		case TaskAssigned, TaskRunning:
			p := tasks[i].Retry
			if t.Number == 0 || !p.Uncertain || t.Number >= p.MaxAttempts {
				uncertain = true
			}
		case TaskFailed, TaskLost, TaskCanceled, TaskSkipped:
			uncertain = true
		}
	}
	for i := range run.Tasks {
		t := &run.Tasks[i]
		switch t.Status {
		case TaskRunning, TaskAssigned:
			if !uncertain && s.endAttempt(i, TaskLost, ErrLost, now) {
				continue
			}
			t.Status = TaskLost
			t.FinishedAt = now
			t.ErrorMessage = "coordinator restarted; task outcome uncertain"
			t.Outcome, t.EndedAt, t.Failure = TaskLost, now, t.ErrorMessage
			uncertain = true
		case TaskSucceeded:
			s.succeeded++
		}
	}
	run.Status = WorkflowRunning
	if uncertain || run.ErrorMessage != "" || !run.CancelRequestedAt.IsZero() {
		reason := run.ErrorMessage
		if reason == "" {
			reason = "coordinator restarted with uncertain work"
		}
		canceled := !run.CancelRequestedAt.IsZero()
		if canceled {
			reason = context.Canceled.Error()
		}
		for i := range run.Tasks {
			if run.Tasks[i].Status == TaskWaiting {
				run.Tasks[i].Status = TaskReady
			}
		}
		s.stop(errors.New(reason), canceled)
		return s
	}
	if run.StartedAt.IsZero() {
		run.StartedAt = now
	}
	for i, n := range g.nodes {
		t := &run.Tasks[i]
		if t.Status == TaskRetryWait {
			s.delay(i, t.NextAttemptAt)
			continue
		}
		if t.Status == TaskSucceeded {
			continue
		}
		for _, dep := range n.dependencies {
			if run.Tasks[g.index[dep]].Status != TaskSucceeded {
				s.remaining[i]++
			}
		}
		if s.remaining[i] == 0 {
			t.Status = TaskReady
			if t.ReadyAt.IsZero() {
				t.ReadyAt = now
			}
			s.ready = append(s.ready, i)
		} else {
			t.Status = TaskPending
		}
	}
	s.finish(now)
	return s
}
