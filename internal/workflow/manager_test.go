package workflow

import (
	"context"
	"fmt"
	"testing"
	"time"
)

// A worker sent Started before receiving cancellation, but its report
// reaches the scheduler after shutdown has begun draining the run.
type lateStart struct{ issued chan struct{} }

func (d lateStart) Dispatch(ctx context.Context, _ string, _ TaskDefinition, fence uint32, report func(Assignment) error) error {
	a := Assignment{WorkerID: "w", SessionID: "s", ID: "claim", Fence: fence}
	if err := report(a); err != nil {
		return err
	}
	close(d.issued)
	<-ctx.Done()
	a.Started = true
	if err := report(a); err != nil {
		return fmt.Errorf("%w: %v", ErrLost, err)
	}
	return ctx.Err()
}

func TestShutdownDrainsLateStart(t *testing.T) {
	d := lateStart{make(chan struct{})}
	m := NewDistributedManager(Engine{"hold": func(context.Context, TaskDefinition) error {
		panic("unexpected local execution")
	}}, 1, 1, d)
	id, err := m.Start(Definition{ID: "w", Tasks: []TaskDefinition{{ID: "a", Type: "hold"}}})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	select {
	case <-d.issued:
	case <-ctx.Done():
		t.Fatal("no assignment")
	}
	if err := m.Shutdown(ctx); err != nil {
		t.Fatal(err)
	}
	run, ok := m.Get(id)
	if !ok || run.Status != WorkflowCanceled || run.Tasks[0].Status != TaskCanceled || run.Tasks[0].StartedAt.IsZero() {
		t.Fatalf("expected acknowledged start and canceled result: %+v", run)
	}
}

func TestManagerOwnsSnapshots(t *testing.T) {
	entered := make(chan struct{})
	release := make(chan struct{})
	observed := make(chan TaskDefinition, 1)
	engine := Engine{
		"block": func(ctx context.Context, _ TaskDefinition) error {
			close(entered)
			select {
			case <-release:
				return nil
			case <-ctx.Done():
				return ctx.Err()
			}
		},
		"inspect": func(ctx context.Context, task TaskDefinition) error {
			observed <- task
			return nil
		},
	}
	m := NewManager(engine, 1)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	defer m.Shutdown(ctx)
	d := Definition{ID: "w", Tasks: []TaskDefinition{{ID: "first", Type: "block"}, {ID: "next", Type: "inspect", DependsOn: []string{"first"}}}}
	id, err := m.Start(d)
	if err != nil {
		t.Fatal(err)
	}
	select {
	case <-entered:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	delete(engine, "inspect")
	d.Tasks[1].ID = "changed"
	d.Tasks[1].DependsOn[0] = "changed"
	snap, ok := m.Get(id)
	if !ok {
		t.Fatal("missing run")
	}
	snap.Tasks[0].Status = TaskFailed
	list := m.List()
	list[0].Status = WorkflowFailed
	fresh, _ := m.Get(id)
	if fresh.Status != WorkflowRunning || fresh.Tasks[0].Status != TaskRunning || fresh.Tasks[1].Status != TaskPending {
		t.Fatalf("snapshot exposed state: %+v", fresh)
	}
	close(release)
	select {
	case got := <-observed:
		if got.ID != "next" || got.DependsOn[0] != "first" {
			t.Fatalf("input mutated: %+v", got)
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
}

func TestShutdownBoundsWaitAndStopsAdmission(t *testing.T) {
	entered := make(chan struct{})
	canceled := make(chan struct{})
	release := make(chan struct{})
	m := NewManager(Engine{"hold": func(ctx context.Context, _ TaskDefinition) error {
		close(entered)
		<-ctx.Done()
		close(canceled)
		<-release
		return nil
	}}, 1)
	d := Definition{ID: "w", Tasks: []TaskDefinition{{ID: "a", Type: "hold"}}}
	id, err := m.Start(d)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	select {
	case <-entered:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	expired, stop := context.WithDeadline(ctx, time.Now().Add(-time.Second))
	defer stop()
	if err := m.Shutdown(expired); err != context.DeadlineExceeded {
		t.Fatalf("shutdown: %v", err)
	}
	select {
	case <-canceled:
	case <-ctx.Done():
		t.Fatal("handler did not receive cancellation")
	}
	if _, err := m.Start(d); err != ErrClosed {
		t.Fatalf("accepted during shutdown: %v", err)
	}
	close(release)
	if err := m.Shutdown(ctx); err != nil {
		t.Fatal(err)
	}
	run, ok := m.Get(id)
	if !ok || run.Status != WorkflowCanceled || run.Tasks[0].Status != TaskCanceled {
		t.Fatalf("terminal state: %+v", run)
	}
}
