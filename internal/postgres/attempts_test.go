package postgres

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/Axel-Vega-Garcia/distributed-workflow-engine/internal/coordinator"
	"github.com/Axel-Vega-Garcia/distributed-workflow-engine/internal/workflow"
	"github.com/jackc/pgx/v5"
)

func BenchmarkRenewal(b *testing.B) {
	s := openTest(b, testURL(b))
	r := liveClaim(b, s)
	b.ResetTimer()
	for range b.N {
		next := nextRevision(r)
		next.Tasks[0].LeaseUntil = r.Tasks[0].LeaseUntil.Add(time.Second)
		if err := s.Commit(r, next); err != nil {
			b.Fatal(err)
		}
		r = next
	}
}

func TestUpgradeExistingAssignments(t *testing.T) {
	url := testURL(t)
	ctx := t.Context()
	db, err := pgx.Connect(ctx, url)
	check(t, err)
	defer db.Close(ctx)
	old, err := migrations.ReadFile("migrations/001_execution.sql")
	check(t, err)
	_, err = db.Exec(ctx, string(old))
	check(t, err)
	_, err = db.Exec(ctx, `
 CREATE TABLE schema_migrations(version text PRIMARY KEY,applied_at timestamptz DEFAULT now());
 INSERT INTO schema_migrations(version) VALUES('001_execution.sql');
 INSERT INTO workflow_definitions VALUES ('old','example','');
 INSERT INTO task_definitions VALUES ('old','a',0,'','noop',0);
 INSERT INTO executions VALUES ('old',true,3,'succeeded',now(),now(),now(),NULL,'');
 INSERT INTO task_executions VALUES ('old','a','succeeded',now(),now(),now(),now(),'');
 INSERT INTO assignments VALUES ('original','old','a','w','s',now(),now(),now(),'succeeded','');`)
	check(t, err)
	s := openTest(t, url)
	r := loaded(t, s)
	task := r.Run.Tasks[0]
	if task.Number != 1 || task.AssignmentID != "original" || task.Outcome != workflow.TaskSucceeded || r.Definition.Tasks[0].Retry.MaxAttempts != 0 {
		t.Fatal(r)
	}
}

func nextRevision(r workflow.Execution) workflow.Execution {
	r.Tasks = slices.Clone(r.Tasks)
	r.Revision++
	return r
}

func liveClaim(t testing.TB, s *Store) workflow.Execution {
	t.Helper()
	d := chain()
	d.Tasks = d.Tasks[:1]
	d.Tasks[0].Retry = workflow.RetryPolicy{MaxAttempts: 2, Uncertain: true}
	r := d.NewExecution("remote", time.Now())
	r.Status = workflow.WorkflowRunning
	r.Tasks[0].Status = workflow.TaskWaiting
	check(t, s.Create(d, r, true))
	a := nextRevision(r)
	a.Tasks[0].Attempt = workflow.Attempt{Number: 1, AssignmentID: "claim", WorkerID: "w", SessionID: "s", AssignedAt: time.Now(), LeaseUntil: time.Now().Add(time.Minute), Outcome: workflow.TaskAssigned}
	a.Tasks[0].Status = workflow.TaskAssigned
	check(t, s.Commit(r, a))
	started := nextRevision(a)
	task := &started.Tasks[0]
	task.Status, task.Outcome, task.StartedAt = workflow.TaskRunning, workflow.TaskRunning, time.Now()
	check(t, s.Commit(a, started))
	return started
}

func TestWrongModeRestorePreservesClaim(t *testing.T) {
	s := openTest(t, testURL(t))
	liveClaim(t, s)
	before := loaded(t, s).Run
	local := workflow.NewManager(coordinator.DemoEngine(), 1)
	if err := local.Restore(s); err == nil {
		t.Fatal("local coordinator accepted unfinished distributed work")
	}
	after := loaded(t, s).Run
	if after.Revision != before.Revision || !slices.Equal(after.Tasks, before.Tasks) {
		t.Fatalf("incompatible startup changed revision %d to %d or modified a claim", before.Revision, after.Revision)
	}
}

func finishClaim(r workflow.Execution, success bool) workflow.Execution {
	done := nextRevision(r)
	done.Status = workflow.WorkflowFailed
	task := &done.Tasks[0]
	task.Status = workflow.TaskLost
	if success {
		done.Status = workflow.WorkflowSucceeded
		task.Status = workflow.TaskSucceeded
	}
	task.Outcome = task.Status
	done.FinishedAt = time.Now()
	task.FinishedAt, task.EndedAt = done.FinishedAt, done.FinishedAt
	return done
}

// Simulate a lease crossing its deadline while the successful result
// waits for the scheduling owner to commit it.
type expiringDispatcher struct {
	store *Store
	calls []string
}

func (d *expiringDispatcher) Dispatch(ctx context.Context, _ string, task workflow.TaskDefinition, fence uint32, report func(workflow.Assignment) error) error {
	id := fmt.Sprintf("%s-%d", task.ID, fence)
	d.calls = append(d.calls, id)
	a := workflow.Assignment{ID: id, Fence: fence, SessionID: "session", WorkerID: "worker", LeaseUntil: time.Now().Add(500 * time.Millisecond)}
	if err := report(a); err != nil {
		return err
	}
	a.Started = true
	if err := report(a); err != nil {
		return err
	}
	if id == "a-1" {
		_, err := d.store.pool.Exec(ctx, "UPDATE assignments SET lease_until=clock_timestamp()-interval '1 second' WHERE id=$1", id)
		return err
	}
	return nil
}

func TestExpiredSuccessCannotReleaseChild(t *testing.T) {
	s := openTest(t, testURL(t))
	d := chain()
	d.Tasks[0].Retry = workflow.RetryPolicy{MaxAttempts: 2, Uncertain: true}
	dispatcher := &expiringDispatcher{store: s}
	m := workflow.NewDistributedManager(coordinator.DemoEngine(), 1, 1, dispatcher)
	check(t, m.Restore(s))
	id, err := m.Start(d)
	check(t, err)
	r := terminal(t, m, id)
	check(t, m.Shutdown(t.Context()))
	if r.Status != workflow.WorkflowSucceeded || !slices.Equal(dispatcher.calls, []string{"a-1", "a-2", "b-1"}) {
		t.Fatal(r, dispatcher.calls)
	}
	var losses, successes int
	check(t, s.pool.QueryRow(t.Context(), `SELECT count(*) FILTER (WHERE status='lost'),
 count(*) FILTER (WHERE status='succeeded') FROM assignments WHERE task_id='a'`).Scan(&losses, &successes))
	if losses != 1 || successes != 1 {
		t.Fatal(losses, successes)
	}
}

func TestLeaseCAS(t *testing.T) {
	s := openTest(t, testURL(t))
	r := liveClaim(t, s)
	renewed := nextRevision(r)
	renewed.Tasks[0].LeaseUntil = r.Tasks[0].LeaseUntil.Add(time.Minute)
	check(t, s.Commit(r, renewed))
	if err := s.Commit(r, renewed); !errors.Is(err, ErrStale) {
		t.Fatal("stale renewal accepted", err)
	}
	if !loaded(t, s).Run.Tasks[0].LeaseUntil.Equal(renewed.Tasks[0].LeaseUntil.Truncate(time.Microsecond)) {
		t.Fatal("lease not durable")
	}
	// Expiry and completion contend for exactly one revision.
	done := make(chan error, 2)
	for _, success := range []bool{true, false} {
		go func() { done <- s.Commit(renewed, finishClaim(renewed, success)) }()
	}
	first, second := <-done, <-done
	if (first == nil) == (second == nil) || !errors.Is(errors.Join(first, second), ErrStale) {
		t.Fatal(first, second)
	}
	if loaded(t, s).Run.Revision != renewed.Revision+1 {
		t.Fatal("multiple winners")
	}
}

func TestExpiredLeaseRejectsRenewalAndSuccess(t *testing.T) {
	s := openTest(t, testURL(t))
	r := liveClaim(t, s)
	_, err := s.pool.Exec(t.Context(), "UPDATE assignments SET lease_until=clock_timestamp()-interval '1 second'")
	check(t, err)
	renewed := nextRevision(r)
	renewed.Tasks[0].LeaseUntil = time.Now().Add(time.Hour)
	for _, next := range []workflow.Execution{renewed, finishClaim(r, true)} {
		if err := s.Commit(r, next); !errors.Is(err, workflow.ErrLeaseExpired) {
			t.Fatal(err)
		}
	}
	check(t, s.Commit(r, finishClaim(r, false)))
	if loaded(t, s).Run.Status != workflow.WorkflowFailed {
		t.Fatal("accepted expired result")
	}
}

type renewingDispatcher struct{}

func (renewingDispatcher) Dispatch(ctx context.Context, _ string, _ workflow.TaskDefinition, fence uint32, report func(workflow.Assignment) error) error {
	a := workflow.Assignment{Fence: fence, ID: "assigned", SessionID: "s", WorkerID: "w", LeaseUntil: time.Now().Add(time.Minute)}
	if err := report(a); err != nil {
		return err
	}
	a.Started = true
	if err := report(a); err != nil {
		return err
	}
	a.Renewal = true
	a.LeaseUntil = time.Now().Add(2 * time.Minute)
	return report(a)
}

func TestLeaseWriteFailureStopsManager(t *testing.T) {
	s := openTest(t, testURL(t))
	_, err := s.pool.Exec(t.Context(), "ALTER TABLE assignments ADD CHECK (lease_until<assigned_at+interval '90 seconds')")
	check(t, err)
	m := workflow.NewDistributedManager(coordinator.DemoEngine(), 1, 1, renewingDispatcher{})
	check(t, m.Restore(s))
	_, err = m.Start(chain())
	check(t, err)
	waitFor(t, m.StorageFailed)
	check(t, m.Shutdown(t.Context()))
	r := loaded(t, s).Run
	if r.Tasks[0].Status != workflow.TaskRunning || r.Tasks[1].Status != workflow.TaskPending {
		t.Fatal(r)
	}
}

func TestRetryRollbackAndPersistedWait(t *testing.T) {
	for _, rollback := range []bool{false, true} {
		t.Run(map[bool]string{false: "restart", true: "rollback"}[rollback], func(t *testing.T) {
			url := testURL(t)
			s := openTest(t, url)
			if rollback {
				_, err := s.pool.Exec(t.Context(), "ALTER TABLE task_executions ADD CHECK(status<>'retry_wait')")
				check(t, err)
			}
			d := chain()
			d.Tasks[0].Retry = workflow.RetryPolicy{MaxAttempts: 2, Failures: true, InitialMS: 500}
			// Stage a crash immediately after committing the failed attempt.
			r := d.NewExecution("id", time.Now())
			r.Status = workflow.WorkflowRunning
			r.Tasks[0].Status = workflow.TaskReady
			check(t, s.Create(d, r, false))
			active := nextRevision(r)
			a := &active.Tasks[0]
			a.Status, a.StartedAt = workflow.TaskRunning, time.Now()
			a.Attempt = workflow.Attempt{Number: 1, AssignmentID: "local", AssignedAt: a.StartedAt, Outcome: workflow.TaskRunning}
			check(t, s.Commit(r, active))
			waiting := nextRevision(active)
			task := &waiting.Tasks[0]
			task.Status, task.Outcome, task.Retryable = workflow.TaskRetryWait, workflow.TaskFailed, true
			task.Failure, task.EndedAt = "transient", time.Now()
			task.NextAttemptAt = task.EndedAt.Add(500 * time.Millisecond)
			err := s.Commit(active, waiting)
			if rollback {
				if err == nil || loaded(t, s).Run.Tasks[0].Outcome != workflow.TaskRunning {
					t.Fatal("partial retry transition")
				}
				return
			}
			check(t, err)
			s.Close()
			s = openTest(t, url)
			m := local(t, s, coordinator.DemoEngine())
			done := terminal(t, m, r.ID)
			if done.Status != workflow.WorkflowSucceeded || done.Tasks[0].Number != 2 || done.Tasks[0].StartedAt.Before(task.NextAttemptAt.Truncate(time.Microsecond)) || done.Tasks[1].StartedAt.Before(done.Tasks[0].FinishedAt) {
				t.Fatal(done)
			}
			var reason string
			check(t, s.pool.QueryRow(t.Context(), "SELECT error_message FROM assignments WHERE id='local' AND retryable AND retry_at IS NOT NULL").Scan(&reason))
			if reason != "transient" {
				t.Fatal(reason)
			}
		})
	}
}
