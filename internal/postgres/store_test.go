package postgres

import (
	"context"
	"crypto/rand"
	"errors"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"reflect"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Axel-Vega-Garcia/distributed-workflow-engine/internal/coordinator"
	"github.com/Axel-Vega-Garcia/distributed-workflow-engine/internal/workflow"
	"github.com/jackc/pgx/v5"
)

// Each test owns one random schema. Only that schema is removed.
func testURL(t testing.TB) string {
	t.Helper()
	raw := os.Getenv("DWE_TEST_DATABASE_URL")
	if raw == "" {
		t.Skip("set DWE_TEST_DATABASE_URL for PostgreSQL integration")
	}
	u, err := url.Parse(raw)
	if err != nil || u.Scheme != "postgres" && u.Scheme != "postgresql" {
		t.Fatal("expected a PostgreSQL URL")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	conn, err := pgx.Connect(ctx, raw)
	if err != nil {
		t.Fatal("cannot connect to test database")
	}
	name := "dwe_test_" + strings.ToLower(rand.Text())
	if _, err := conn.Exec(ctx, "CREATE SCHEMA "+name); err != nil {
		conn.Close(ctx)
		t.Fatal(err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		defer conn.Close(ctx)
		if _, err := conn.Exec(ctx, "DROP SCHEMA "+name+" CASCADE"); err != nil {
			t.Error(err)
		}
	})
	q := u.Query()
	q.Set("search_path", name)
	u.RawQuery = q.Encode()
	return u.String()
}

func openTest(t testing.TB, url string) *Store {
	t.Helper()
	s, err := Open(url)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(s.Close)
	return s
}

func check(t testing.TB, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func loaded(t testing.TB, s *Store) workflow.StoredRun {
	t.Helper()
	rows, err := s.Load()
	check(t, err)
	if len(rows) != 1 {
		t.Fatalf("got %d runs, want one", len(rows))
	}
	return rows[0]
}

func local(t testing.TB, s workflow.Store, engine workflow.Engine) *workflow.Manager {
	t.Helper()
	m := workflow.NewManagerWithWorkers(engine, 8, 2)
	if s != nil {
		check(t, m.Restore(s))
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		check(t, m.Shutdown(ctx))
	})
	return m
}

func waitFor(t testing.TB, done func() bool) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for !done() {
		if time.Now().After(deadline) {
			t.Fatal("timed out waiting for state")
		}
		time.Sleep(time.Millisecond)
	}
}

func terminal(t testing.TB, m *workflow.Manager, id string) workflow.Execution {
	t.Helper()
	var r workflow.Execution
	waitFor(t, func() bool {
		var ok bool
		r, ok = m.Get(id)
		return ok && !r.FinishedAt.IsZero()
	})
	return r
}

func chain() workflow.Definition {
	return workflow.Definition{ID: "chain", Name: "example", Tasks: []workflow.TaskDefinition{
		{ID: "a", Type: "noop"}, {ID: "b", Type: "noop", DependsOn: []string{"a"}},
	}}
}

func TestMigrationOwnershipAndRecovery(t *testing.T) {
	url := testURL(t)
	s := openTest(t, url)
	if other, err := Open(url); err == nil {
		other.Close()
		t.Fatal("second writer acquired ownership")
	}
	check(t, s.migrate())
	var versions int
	check(t, s.pool.QueryRow(t.Context(), "SELECT count(*) FROM schema_migrations").Scan(&versions))
	if versions != 3 {
		t.Fatal(versions)
	}
	d := chain()
	d.Tasks = append([]workflow.TaskDefinition{{ID: "join", Name: "last", Type: "work", DurationMS: 1, DependsOn: []string{"b", "a"}}}, d.Tasks...)
	check(t, s.Create(d, d.NewExecution("pending", time.Now()), false))
	rec := loaded(t, s)
	if !reflect.DeepEqual(rec.Definition.Tasks[0], d.Tasks[0]) || rec.Definition.Name != d.Name || rec.Run.Status != workflow.WorkflowPending {
		t.Fatal(rec)
	}
	s.Close()
	s = openTest(t, url)
	m := local(t, s, coordinator.DemoEngine())
	r := terminal(t, m, "pending")
	if r.Status != workflow.WorkflowSucceeded || r.Tasks[0].StartedAt.Before(r.Tasks[2].FinishedAt) {
		t.Fatal(r)
	}
	s.Close()
	restart := local(t, openTest(t, url), workflow.Engine{})
	got, ok := restart.Get(r.ID)
	if !ok || got.Status != r.Status || got.Revision != r.Revision || !got.FinishedAt.Equal(r.FinishedAt.Truncate(time.Microsecond)) {
		t.Fatal(got)
	}
}

func TestConcurrentPersistence(t *testing.T) {
	s := openTest(t, testURL(t))
	m := local(t, s, coordinator.DemoEngine())
	var wg sync.WaitGroup
	for range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if _, err := m.Start(chain()); err != nil {
				t.Error(err)
			}
		}()
	}
	wg.Wait()
	for _, r := range m.List() {
		terminal(t, m, r.ID)
	}
	rows, err := s.Load()
	check(t, err)
	if len(rows) != 8 {
		t.Fatal(len(rows))
	}
	for _, rec := range rows {
		r := rec.Run
		if r.Status != workflow.WorkflowSucceeded || r.Tasks[1].ReadyAt.Before(r.Tasks[0].FinishedAt) {
			t.Fatal(r)
		}
	}
}

func TestCancellationPersistence(t *testing.T) {
	s := openTest(t, testURL(t))
	started := make(chan struct{})
	m := local(t, s, workflow.Engine{"noop": func(ctx context.Context, _ workflow.TaskDefinition) error {
		close(started)
		<-ctx.Done()
		return ctx.Err()
	}})
	id, err := m.Start(chain())
	check(t, err)
	select {
	case <-started:
	case <-time.After(5 * time.Second):
		t.Fatal("handler never started")
	}
	check(t, m.Cancel(id))
	terminal(t, m, id)
	r := loaded(t, s).Run
	if r.CancelRequestedAt.IsZero() || r.Status != workflow.WorkflowCanceled || r.Tasks[0].Status != workflow.TaskCanceled || r.Tasks[1].Status != workflow.TaskSkipped {
		t.Fatal(r)
	}
}

func TestRollbackStopsDispatch(t *testing.T) {
	s := openTest(t, testURL(t))
	_, err := s.pool.Exec(t.Context(), "ALTER TABLE task_executions ADD CHECK (task_id <> 'b' OR status <> 'ready')")
	check(t, err)
	var calls atomic.Int32
	m := local(t, s, workflow.Engine{"noop": func(context.Context, workflow.TaskDefinition) error { calls.Add(1); return nil }})
	id, err := m.Start(chain())
	check(t, err)
	waitFor(t, m.StorageFailed)
	check(t, m.Shutdown(t.Context()))
	r := loaded(t, s).Run
	snapshot, _ := m.Get(id)
	if calls.Load() != 1 || r.Revision != 1 || r.Tasks[0].Status != workflow.TaskRunning || r.Tasks[1].Status != workflow.TaskPending || snapshot.Tasks[0].Status != r.Tasks[0].Status {
		t.Fatal(r, snapshot, calls.Load())
	}
	var events int
	check(t, s.pool.QueryRow(t.Context(), "SELECT count(*) FROM execution_events WHERE status='succeeded'").Scan(&events))
	if events != 0 {
		t.Fatal("completion history escaped rollback")
	}
	recovered := local(t, s, coordinator.DemoEngine())
	got, _ := recovered.Get(id)
	if got.Status != workflow.WorkflowFailed || got.Tasks[0].Status != workflow.TaskLost || got.Tasks[1].Status != workflow.TaskSkipped {
		t.Fatal(got)
	}
}

// Each statement succeeds. Only the final transaction boundary reports the
// violation, so checking individual command tags cannot establish durability.
func TestDeferredCommitFailures(t *testing.T) {
	t.Run("admission", func(t *testing.T) {
		s := openTest(t, testURL(t))
		_, err := s.pool.Exec(t.Context(), `ALTER TABLE task_definitions
 ADD UNIQUE(execution_id,name) DEFERRABLE INITIALLY DEFERRED`)
		check(t, err)
		m := local(t, s, coordinator.DemoEngine())
		id, err := m.Start(chain()) // both names are empty
		if id != "" || !errors.Is(err, workflow.ErrStorage) || !m.StorageFailed() || len(m.List()) != 0 {
			t.Fatalf("admission escaped rollback: %q %v", id, err)
		}
		var count int
		check(t, s.pool.QueryRow(t.Context(), "SELECT count(*) FROM workflow_definitions").Scan(&count))
		if count != 0 {
			t.Fatal("partial definition")
		}
	})
	t.Run("completion", func(t *testing.T) {
		s := openTest(t, testURL(t))
		// The first task's success and the child's readiness share a revision.
		_, err := s.pool.Exec(t.Context(), `CREATE FUNCTION reject_ready() RETURNS trigger
 LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'reject child'; END $$;
 CREATE CONSTRAINT TRIGGER reject_ready AFTER UPDATE ON task_executions
 DEFERRABLE INITIALLY DEFERRED FOR EACH ROW WHEN (NEW.task_id='b' AND NEW.status='ready')
 EXECUTE FUNCTION reject_ready()`)
		check(t, err)
		m := local(t, s, coordinator.DemoEngine())
		id, err := m.Start(chain())
		check(t, err)
		waitFor(t, m.StorageFailed)
		check(t, m.Shutdown(t.Context()))
		snapshot, _ := m.Get(id)
		for _, r := range []workflow.Execution{snapshot, loaded(t, s).Run} {
			if r.Revision != 1 || r.Tasks[0].Status != workflow.TaskRunning || r.Tasks[1].Status != workflow.TaskPending {
				t.Fatal("uncommitted result published", r)
			}
		}
		if s.owner.Conn().PgConn().TxStatus() != 'I' {
			t.Fatal("writer left in a transaction")
		}
	})
}

func TestConcurrentRetryMerge(t *testing.T) {
	s := openTest(t, testURL(t))
	var attempted sync.Map
	both := make(chan struct{})
	var arrived atomic.Int32
	m := local(t, s, workflow.Engine{"noop": func(ctx context.Context, task workflow.TaskDefinition) error {
		if task.ID == "merge" {
			return nil
		}
		if _, retry := attempted.LoadOrStore(task.ID, true); !retry {
			if arrived.Add(1) == 2 {
				close(both)
			}
			select {
			case <-both:
				return errors.New("transient")
			case <-ctx.Done():
				return ctx.Err()
			}
		}
		return nil
	}})
	d := chain()
	d.Tasks[1].DependsOn = nil
	for i := range d.Tasks {
		d.Tasks[i].Retry = workflow.RetryPolicy{MaxAttempts: 2, Failures: true, InitialMS: 1}
	}
	d.Tasks = append(d.Tasks, workflow.TaskDefinition{ID: "merge", Type: "noop", DependsOn: []string{"a", "b"}})
	id, err := m.Start(d)
	check(t, err)
	terminal(t, m, id)
	r := loaded(t, s).Run
	if r.Status != workflow.WorkflowSucceeded || r.Tasks[2].Number != 1 {
		t.Fatal(r)
	}
	for _, parent := range r.Tasks[:2] {
		if parent.Number != 2 || r.Tasks[2].ReadyAt.Before(parent.FinishedAt) {
			t.Fatal(r)
		}
	}
	var retries int
	check(t, s.pool.QueryRow(t.Context(), `SELECT count(*) FROM assignments WHERE status='failed'
 AND attempt_no=1 AND retryable AND retry_at IS NOT NULL`).Scan(&retries))
	if retries != 2 {
		t.Fatalf("persisted %d retry decisions", retries)
	}
}

func TestSubmissionRollback(t *testing.T) {
	s := openTest(t, testURL(t))
	m := local(t, s, coordinator.DemoEngine())
	invalid := chain()
	invalid.Tasks[0].Name = "bad\x00input"
	if _, err := m.Start(invalid); err == nil || m.StorageFailed() {
		t.Fatal("invalid definition reached the database")
	}
	_, err := s.pool.Exec(t.Context(), "ALTER TABLE dependencies ADD CHECK (false)")
	check(t, err)
	if id, err := m.Start(chain()); id != "" || !errors.Is(err, workflow.ErrStorage) {
		t.Fatal(id, err)
	}
	var count int
	check(t, s.pool.QueryRow(t.Context(), "SELECT count(*) FROM workflow_definitions").Scan(&count))
	if count != 0 || len(m.List()) != 0 {
		t.Fatal("partial admission")
	}
}

type testDispatcher struct{ sent atomic.Bool }

func (d *testDispatcher) Dispatch(_ context.Context, _ string, _ workflow.TaskDefinition, fence uint32, report func(workflow.Assignment) error) error {
	if err := report(workflow.Assignment{WorkerID: "worker", SessionID: "session", ID: "claim", Fence: fence, LeaseUntil: time.Now().Add(time.Second)}); err != nil {
		return err
	}
	d.sent.Store(true)
	return nil
}

func TestAssignmentRollbackBlocksSend(t *testing.T) {
	s := openTest(t, testURL(t))
	_, err := s.pool.Exec(t.Context(), "ALTER TABLE assignments ADD CHECK (false)")
	check(t, err)
	dispatcher := &testDispatcher{}
	m := workflow.NewDistributedManager(coordinator.DemoEngine(), 1, 1, dispatcher)
	check(t, m.Restore(s))
	_, err = m.Start(chain())
	check(t, err)
	waitFor(t, m.StorageFailed)
	check(t, m.Shutdown(t.Context()))
	r := loaded(t, s).Run
	if dispatcher.sent.Load() || r.Tasks[0].Status != workflow.TaskWaiting || r.Tasks[0].AssignmentID != "" {
		t.Fatal("uncommitted dispatch", r)
	}
}

func TestDisconnectedOwnerRejectsSubmission(t *testing.T) {
	s := openTest(t, testURL(t))
	m := local(t, s, coordinator.DemoEngine())
	if !m.Ready() {
		t.Fatal("healthy owner not ready")
	}
	check(t, s.owner.Conn().Close(t.Context()))
	h := coordinator.Routes(m)
	for path, status := range map[string]int{"/healthz": 200, "/readyz": 503} {
		w := httptest.NewRecorder()
		h.ServeHTTP(w, httptest.NewRequest(http.MethodGet, path, nil))
		if w.Code != status {
			t.Fatalf("%s: got %d, want %d", path, w.Code, status)
		}
	}
	for range 2 {
		w := httptest.NewRecorder()
		h.ServeHTTP(w, httptest.NewRequest(http.MethodPost, "/workflows", strings.NewReader(`{"id":"x","tasks":[{"id":"a","type":"noop"}]}`)))
		if w.Code != 503 || w.Header().Get("Location") != "" || len(m.List()) != 0 {
			t.Fatal(w.Code, m.List())
		}
	}
	rows, err := s.Load()
	check(t, err)
	if len(rows) != 0 {
		t.Fatal(rows)
	}
}

func TestStaleAndDuplicateCompletion(t *testing.T) {
	s := openTest(t, testURL(t))
	d := chain()
	d.Tasks = d.Tasks[:1]
	r := d.NewExecution("remote", time.Now())
	r.Status = workflow.WorkflowRunning
	r.Tasks[0].Status = workflow.TaskWaiting
	check(t, s.Create(d, r, true))
	next := func(r workflow.Execution) workflow.Execution { r.Revision++; r.Tasks = slices.Clone(r.Tasks); return r }
	a := next(r)
	task := &a.Tasks[0]
	task.Number = 1
	task.LeaseUntil = time.Now().Add(time.Minute)
	task.AssignmentID, task.SessionID, task.WorkerID = "claim", "session", "worker"
	task.Status, task.AssignedAt = workflow.TaskAssigned, time.Now()
	check(t, s.Commit(r, a))
	running := next(a)
	running.Tasks[0].Status, running.Tasks[0].StartedAt = workflow.TaskRunning, time.Now()
	check(t, s.Commit(a, running))
	done := next(running)
	done.Status, done.FinishedAt = workflow.WorkflowSucceeded, time.Now()
	done.Tasks[0].Status, done.Tasks[0].FinishedAt = workflow.TaskSucceeded, done.FinishedAt
	stale, wrong := running, done
	stale.Tasks, wrong.Tasks = slices.Clone(stale.Tasks), slices.Clone(wrong.Tasks)
	stale.Tasks[0].SessionID, wrong.Tasks[0].SessionID = "old", "old"
	if err := s.Commit(stale, wrong); !errors.Is(err, ErrStale) {
		t.Fatal(err)
	}
	if got := loaded(t, s).Run; got.Status != workflow.WorkflowRunning || got.Revision != running.Revision {
		t.Fatal(got)
	}
	check(t, s.Commit(running, done))
	if err := s.Commit(running, done); !errors.Is(err, ErrStale) {
		t.Fatal(err)
	}
	got := loaded(t, s)
	if !got.Distributed || got.Run.Tasks[0].SessionID != "session" || got.Run.Status != workflow.WorkflowSucceeded {
		t.Fatal(got)
	}
}
