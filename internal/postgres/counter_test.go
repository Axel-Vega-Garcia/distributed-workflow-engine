package postgres

import (
	"context"
	"errors"
	"fmt"
	"github.com/Axel-Vega-Garcia/distributed-workflow-engine/internal/telemetry"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"sync"
	"testing"
	"time"

	"github.com/Axel-Vega-Garcia/distributed-workflow-engine/internal/workflow"
	"github.com/jackc/pgx/v5"
)

// Seed one valid running claim without starting a worker. The process tests
// exercise the real admission, stream, RPC and completion paths.
func counterClaim(t testing.TB, s *Store, id string) workflow.CounterRequest {
	t.Helper()
	d := workflow.Definition{ID: "counter", Tasks: []workflow.TaskDefinition{{ID: "add", Type: workflow.Increment, Name: "orders"}}}
	r := d.NewExecution(id, time.Now())
	r.Status = workflow.WorkflowRunning
	r.Tasks[0].Status = workflow.TaskWaiting
	check(t, s.Create(d, r, true))
	a := nextRevision(r)
	a.Tasks[0].Status = workflow.TaskAssigned
	a.Tasks[0].Attempt = workflow.Attempt{Number: 1, AssignmentID: "claim-" + id, WorkerID: "w", SessionID: "s", AssignedAt: time.Now(), LeaseUntil: time.Now().Add(time.Minute), Outcome: workflow.TaskAssigned}
	check(t, s.Commit(r, a))
	running := nextRevision(a)
	task := &running.Tasks[0]
	task.Status, task.Outcome, task.StartedAt = workflow.TaskRunning, workflow.TaskRunning, time.Now()
	check(t, s.Commit(a, running))
	return workflow.CounterRequest{ExecutionID: id, TaskID: "add", AssignmentID: task.AssignmentID, WorkerID: "w", SessionID: "s", Fence: 1, IdempotencyKey: task.IdempotencyKey, Counter: "orders"}
}

func verifyCounter(t testing.TB, db interface {
	QueryRow(context.Context, string, ...any) pgx.Row
}, n int) {
	t.Helper()
	var count, value int
	check(t, db.QueryRow(t.Context(), `SELECT (SELECT count(*) FROM counter_operations),
 COALESCE((SELECT value FROM counters WHERE name='orders'),0)`).Scan(&count, &value))
	if count != n || value != n {
		t.Fatalf("receipts=%d, durable value=%d, want %d", count, value, n)
	}
}

func TestCounterConcurrentReplayAndReopen(t *testing.T) {
	url := testURL(t)
	s := openTest(t, url)
	q := counterClaim(t, s, "first")
	baseline := testutil.ToFloat64(telemetry.Suppressed)
	var wg sync.WaitGroup
	start := make(chan struct{})
	results := make(chan workflow.CounterResult, 12)
	for range cap(results) {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			result, err := s.Increment(q)
			if err != nil {
				t.Error(err)
				return
			}
			results <- result
		}()
	}
	close(start)
	wg.Wait()
	close(results)
	fresh := 0
	for result := range results {
		if result.Value != 1 {
			t.Fatal(result)
		}
		if !result.Replayed {
			fresh++
		}
	}
	if testutil.ToFloat64(telemetry.Suppressed) != baseline+11 {
		t.Fatal("wrong suppression count")
	}
	if fresh != 1 {
		t.Fatalf("fresh deliveries: %d", fresh)
	}
	verifyCounter(t, s.pool, 1)
	other := counterClaim(t, s, "second")
	if other.IdempotencyKey == q.IdempotencyKey {
		t.Fatal("execution keys collide")
	}
	v, err := s.Increment(other)
	check(t, err)
	if v.Value != 2 || v.Replayed {
		t.Fatal(v)
	}
	s.Close()
	s = openTest(t, url)
	v, err = s.Increment(q)
	check(t, err)
	if v.Value != 1 || !v.Replayed {
		t.Fatal("did not return the original result", v)
	}
	verifyCounter(t, s.pool, 2)
	changed := q
	changed.Counter = "other"
	if _, err = s.Increment(changed); !errors.Is(err, workflow.ErrCounterConflict) {
		t.Fatal(err)
	}
	changed = other
	changed.IdempotencyKey = q.IdempotencyKey
	if _, err = s.Increment(changed); !errors.Is(err, workflow.ErrCounterConflict) {
		t.Fatal(err)
	}
	verifyCounter(t, s.pool, 2)
}

func TestCounterOwnershipAndRollback(t *testing.T) {
	s := openTest(t, testURL(t))
	q := counterClaim(t, s, "one")
	for _, change := range []func(*workflow.CounterRequest){
		func(c *workflow.CounterRequest) { c.Fence++ },
		func(c *workflow.CounterRequest) { c.SessionID = "dead" },
		func(c *workflow.CounterRequest) { c.WorkerID = "other" },
		func(c *workflow.CounterRequest) { c.AssignmentID = "stale" },
	} {
		stale := q
		change(&stale)
		if _, err := s.Increment(stale); !errors.Is(err, workflow.ErrNotOwner) {
			t.Fatal(err)
		}
	}
	verifyCounter(t, s.pool, 0)
	_, err := s.pool.Exec(t.Context(), "ALTER TABLE counter_operations ADD CONSTRAINT reject_receipt CHECK(false)")
	check(t, err)
	if _, err := s.Increment(q); err == nil {
		t.Fatal("receipt insert should fail")
	}
	verifyCounter(t, s.pool, 0)
	_, err = s.pool.Exec(t.Context(), "ALTER TABLE counter_operations DROP CONSTRAINT reject_receipt; UPDATE assignments SET lease_until=clock_timestamp()")
	check(t, err)
	if _, err = s.Increment(q); !errors.Is(err, workflow.ErrNotOwner) {
		t.Fatal(err)
	}
	verifyCounter(t, s.pool, 0)
}

func TestCounterCancelSerialization(t *testing.T) {
	s := openTest(t, testURL(t))
	q := counterClaim(t, s, "cancel")
	r := loaded(t, s).Run
	canceled := nextRevision(r)
	canceled.CancelRequestedAt = time.Now()
	start := make(chan struct{})
	result := make(chan error, 1)
	go func() { <-start; _, err := s.Increment(q); result <- err }()
	close(start)
	check(t, s.Commit(r, canceled))
	err := <-result
	switch {
	case err == nil:
		verifyCounter(t, s.pool, 1)
	case errors.Is(err, workflow.ErrNotOwner):
		verifyCounter(t, s.pool, 0)
	default:
		t.Fatal(err)
	}
	if _, err = s.Increment(q); !errors.Is(err, workflow.ErrNotOwner) {
		t.Fatal("counter accepted after cancellation", err)
	}
}

func TestCounterInterruptedWriter(t *testing.T) {
	s := openTest(t, testURL(t))
	q := counterClaim(t, s, "outage")
	check(t, s.owner.Conn().Close(t.Context()))
	if _, err := s.Increment(q); err == nil {
		t.Fatal("disconnected writer returned success")
	}
	verifyCounter(t, s.pool, 0)
}

func TestDurableCancelRacesResult(t *testing.T) {
	for _, outcome := range []string{"success", "retry"} {
		t.Run(outcome, func(t *testing.T) {
			s := openTest(t, testURL(t))
			entered, release := make(chan struct{}), make(chan struct{})
			engine := workflow.Engine{"test": func(ctx context.Context, _ workflow.TaskDefinition) error {
				close(entered)
				select {
				case <-release:
				case <-ctx.Done():
					return ctx.Err()
				}
				if outcome == "retry" {
					return errors.New("temporary")
				}
				return nil
			}}
			m := local(t, s, engine)
			d := workflow.Definition{ID: "cancel", Tasks: []workflow.TaskDefinition{{ID: "a", Type: "test", Retry: workflow.RetryPolicy{MaxAttempts: 2, Failures: true, InitialMS: 30000}}}}
			id, err := m.Start(d)
			check(t, err)
			select {
			case <-entered:
			case <-time.After(5 * time.Second):
				t.Fatal("missing running task")
			}
			canceled := make(chan error, 1)
			go func() { <-release; canceled <- m.Cancel(id) }()
			close(release)
			cancelErr := <-canceled
			terminal(t, m, id)
			r := loaded(t, s).Run
			if cancelErr == nil {
				if r.Status != workflow.WorkflowCanceled || r.CancelRequestedAt.IsZero() {
					t.Fatal("accepted cancellation lost", r)
				}
			} else if !errors.Is(cancelErr, workflow.ErrInactive) || r.Status != workflow.WorkflowSucceeded || outcome != "success" {
				t.Fatal(cancelErr, r)
			}
			if r.Tasks[0].Number != 1 || !r.Tasks[0].NextAttemptAt.IsZero() {
				t.Fatal("unexpected retry", r)
			}
		})
	}
}

func BenchmarkCounter(b *testing.B) {
	for _, replay := range []bool{false, true} {
		b.Run(map[bool]string{true: "replay", false: "first"}[replay], func(b *testing.B) {
			s := openTest(b, testURL(b))
			requests := make([]workflow.CounterRequest, b.N)
			for i := range requests {
				requests[i] = counterClaim(b, s, fmt.Sprintf("run-%d", i))
				if replay {
					_, err := s.Increment(requests[i])
					check(b, err)
				}
			}
			b.ResetTimer()
			for _, q := range requests {
				got, err := s.Increment(q)
				if err != nil || got.Replayed != replay {
					b.Fatal(got, err)
				}
			}
			b.StopTimer()
			verifyCounter(b, s.pool, b.N)
		})
	}
}
