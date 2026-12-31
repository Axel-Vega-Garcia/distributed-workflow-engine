package workflow

import (
	m "github.com/Axel-Vega-Garcia/distributed-workflow-engine/internal/telemetry"
	"log/slog"
	"time"
)

// Only the scheduling owner writes this projection. Publish touched tasks
// after persistence, so a rolled-back success cannot increment a counter.
type observation struct {
	status TaskStatus
	number uint32
}

func occupancy(status TaskStatus, delta float64) {
	switch status {
	case TaskReady:
		m.Ready.Add(delta)
	case TaskWaiting:
		m.Waiting.Add(delta)
	case TaskRunning:
		m.Running.Add(delta)
	}
}

func (s *scheduler) touch(i int) {
	if s.observed != nil {
		s.changed = append(s.changed, i)
	}
}

func (s *scheduler) observe() {
	for _, i := range s.changed {
		t := s.run.Tasks[i]
		old := s.observed[i]
		if old.status == t.Status && old.number == t.Number {
			continue
		}
		s.observed[i] = observation{t.Status, t.Number}
		occupancy(old.status, -1)
		occupancy(t.Status, 1)
		if t.Number > old.number {
			m.Dispatched.Inc()
			m.Scheduling.Observe(max(0, t.AssignedAt.Sub(t.ReadyAt).Seconds()))
			if t.Number > 1 {
				m.Retries.Inc()
			}
		}
		if old.status == TaskAssigned && t.Status == TaskRunning {
			m.Assignment.Observe(max(0, t.StartedAt.Sub(t.AssignedAt).Seconds()))
		}
		if (old.status == TaskRunning || old.status == TaskAssigned) && !t.EndedAt.IsZero() {
			m.Attempts.WithLabelValues(string(t.Outcome)).Inc()
			if !t.StartedAt.IsZero() {
				m.TaskTime.Observe(max(0, t.EndedAt.Sub(t.StartedAt).Seconds()))
			}
			if t.Outcome == TaskLost || t.Outcome == TaskFailed {
				slog.Warn("attempt ended", "execution", s.run.ID, "task", t.TaskID, "attempt", t.Number, "worker", t.WorkerID, "outcome", t.Outcome, "retry", t.Retryable)
			}
		}
		if !t.FinishedAt.IsZero() {
			m.Tasks.WithLabelValues(string(t.Status)).Inc()
			if t.Status == TaskSucceeded && t.Number > 1 {
				m.RecoveredTasks.Inc()
			}
			if t.Exhausted {
				m.Exhausted.Inc()
			}
		}
	}
	s.changed = s.changed[:0]
}

// Only count terminal transitions performed during this restart.
func (s *scheduler) observeReconciled(prior Execution) {
	current := s.run
	s.run = &prior
	s.startMetrics()
	s.run = current
	for i := range current.Tasks {
		s.touch(i)
	}
	s.finishMetrics()
}

func (s *scheduler) startMetrics() {
	m.Active.Inc()
	s.observed = make([]observation, len(s.run.Tasks))
	for i, t := range s.run.Tasks {
		s.observed[i] = observation{t.Status, t.Number}
		occupancy(t.Status, 1)
	}
}

func (s *scheduler) finishMetrics() {
	s.observe()
	m.Active.Dec()
	retried := false
	for _, o := range s.observed {
		occupancy(o.status, -1)
		retried = retried || o.number > 1
	}
	r := s.run
	if r.FinishedAt.IsZero() {
		return
	}
	m.Workflows.WithLabelValues(string(r.Status)).Inc()
	m.WorkflowTime.Observe(max(0, r.FinishedAt.Sub(r.CreatedAt).Seconds()))
	if retried && r.Status == WorkflowSucceeded {
		m.RecoveredRuns.Inc()
	}
	slog.Info("workflow finished", "workflow", r.WorkflowID, "execution", r.ID, "status", r.Status)
}

func (mgr *Manager) Ready() bool {
	mgr.mu.RLock()
	available := !mgr.closing && !mgr.StorageFailed() && len(mgr.active) < mgr.limit
	probe, durable := mgr.store.(interface{ Ready() bool })
	mgr.mu.RUnlock()
	return available && (!durable || probe.Ready())
}

func observeRestore(start time.Time, err error) {
	m.Recovery.Observe(time.Since(start).Seconds())
	if err != nil {
		slog.Error("restore failed")
	} else {
		slog.Info("restore complete", "elapsed", time.Since(start))
	}
}
