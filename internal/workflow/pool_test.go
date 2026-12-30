package workflow

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"
)

func await[T any](t *testing.T, ch <-chan T) T {
	t.Helper()
	select {
	case v := <-ch:
		return v
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for synchronization")
	}
	var zero T
	return zero
}

type outcome struct {
	run *Execution
	err error
}

func startPool(t *testing.T, e Engine, d Definition, n int) (context.CancelFunc, <-chan outcome) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	done := make(chan outcome, 1)
	go func() {
		run, err := e.RunWithWorkers(ctx, "run", d, n)
		done <- outcome{run, err}
	}()
	return cancel, done
}

func TestPoolBoundAndSingleDispatch(t *testing.T) {
	for _, workers := range []int{1, 2, 4, 8} {
		t.Run(fmt.Sprint(workers), func(t *testing.T) {
			d := Definition{ID: "w"}
			for i := 0; i < 16; i++ {
				d.Tasks = append(d.Tasks, task(fmt.Sprint(i)))
			}
			entered := make(chan string, 16)
			gate := make(chan struct{})
			var mu sync.Mutex
			running, peak := 0, 0
			e := Engine{"": func(ctx context.Context, task TaskDefinition) error {
				mu.Lock()
				running++
				peak = max(peak, running)
				mu.Unlock()
				entered <- task.ID
				select {
				case <-gate:
				case <-ctx.Done():
					return ctx.Err()
				}
				mu.Lock()
				running--
				mu.Unlock()
				return nil
			}}
			_, done := startPool(t, e, d, workers)
			seen := map[string]bool{}
			for i := 0; i < len(d.Tasks); i++ {
				id := await(t, entered)
				if seen[id] || (workers == 1 && id != fmt.Sprint(i)) {
					t.Fatalf("unexpected dispatch %s", id)
				}
				seen[id] = true
				if i+1 == workers {
					close(gate)
				}
			}
			got := await(t, done)
			if got.err != nil || got.run.Status != WorkflowSucceeded || running != 0 || peak != workers || len(entered) != 0 {
				t.Fatalf("peak=%d running=%d extra=%d result=%+v", peak, running, len(entered), got)
			}
		})
	}
}

func TestPoolForkJoin(t *testing.T) {
	d := Definition{ID: "join", Tasks: []TaskDefinition{
		task("end", "left", "right"), task("left", "start"), task("right", "start"), task("start"),
	}}
	entered := make(chan string, 4)
	release := make(chan struct{})
	e := Engine{"": func(ctx context.Context, t TaskDefinition) error {
		entered <- t.ID
		if t.ID != "left" && t.ID != "right" {
			return nil
		}
		select {
		case <-release:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}}
	_, done := startPool(t, e, d, 8)
	if await(t, entered) != "start" {
		t.Fatal("root must run first")
	}
	a, b := await(t, entered), await(t, entered)
	if a == b || a == "end" || b == "end" {
		t.Fatal("join executed before both branches")
	}
	close(release)
	got := await(t, done)
	if got.err != nil || await(t, entered) != "end" || got.run.Status != WorkflowSucceeded {
		t.Fatalf("result: %+v", got)
	}
	for _, i := range []int{1, 2} {
		if got.run.Tasks[0].StartedAt.Before(got.run.Tasks[i].FinishedAt) {
			t.Fatal("early merge")
		}
	}
}

func TestPoolFailureDrainsSiblings(t *testing.T) {
	primary := errors.New("original failure")
	secondary := errors.New("cleanup failure")
	entered := make(chan string, 3)
	fail := make(chan struct{})
	canceled := make(chan struct{})
	release := make(chan struct{})
	d := Definition{ID: "w", Tasks: []TaskDefinition{task("root"), task("fail", "root"), task("other", "root"), task("wait", "root"), task("queued", "root"), task("child", "fail")}}
	e := Engine{"": func(ctx context.Context, task TaskDefinition) error {
		if task.ID == "root" {
			return nil
		}
		entered <- task.ID
		switch task.ID {
		case "fail":
			select {
			case <-fail:
				return primary
			case <-ctx.Done():
				return ctx.Err()
			}
		case "other":
			<-ctx.Done()
			return secondary
		case "wait":
			<-ctx.Done()
			close(canceled)
			<-release
			return ctx.Err()
		default:
			return errors.New("unexpected dispatch")
		}
	}}
	_, done := startPool(t, e, d, 3)
	for range 3 {
		await(t, entered)
	}
	close(fail)
	await(t, canceled)
	select {
	case <-done:
		t.Fatal("reported completion before sibling exited")
	default:
	}
	close(release)
	got := await(t, done)
	if !errors.Is(got.err, primary) || got.run.Status != WorkflowFailed || !strings.Contains(got.run.ErrorMessage, primary.Error()) || got.run.Tasks[2].ErrorMessage != secondary.Error() || len(entered) > 0 {
		t.Fatalf("failure lost: %+v err=%v", got.run, got.err)
	}
	checkOutcomes(t, got.run, TaskSucceeded, TaskFailed, TaskFailed, TaskCanceled, TaskSkipped, TaskSkipped)
}

func checkOutcomes(t *testing.T, run *Execution, want ...TaskStatus) {
	t.Helper()
	for i, status := range want {
		task := run.Tasks[i]
		if task.Status != status || task.FinishedAt.IsZero() || run.FinishedAt.Before(task.FinishedAt) || (status == TaskSkipped) != task.StartedAt.IsZero() {
			t.Fatalf("task %d: %+v, want %s", i, task, status)
		}
	}
}

func TestPoolCancellation(t *testing.T) {
	entered := make(chan struct{}, 4)
	d := Definition{ID: "w", Tasks: []TaskDefinition{task("a"), task("b"), task("waiting"), task("blocked", "a")}}
	e := Engine{"": func(ctx context.Context, _ TaskDefinition) error {
		entered <- struct{}{}
		<-ctx.Done()
		return ctx.Err()
	}}
	cancel, done := startPool(t, e, d, 2)
	await(t, entered)
	await(t, entered)
	cancel()
	got := await(t, done)
	if !errors.Is(got.err, context.Canceled) || got.run.Status != WorkflowCanceled || len(entered) > 0 {
		t.Fatalf("cancellation: %+v", got)
	}
	checkOutcomes(t, got.run, TaskCanceled, TaskCanceled, TaskSkipped, TaskSkipped)
	ctx, stop := context.WithCancel(context.Background())
	stop()
	run, err := e.RunWithWorkers(ctx, "pre", d, 4)
	if !errors.Is(err, context.Canceled) || len(entered) > 0 {
		t.Fatalf("canceled before submission: %v", err)
	}
	checkOutcomes(t, run, TaskSkipped, TaskSkipped, TaskSkipped, TaskSkipped)
	if _, err := e.RunWithWorkers(ctx, "invalid", d, 0); err == nil {
		t.Fatal("accepted zero workers")
	}
}

func TestPoolRejectsDuplicateCompletion(t *testing.T) {
	d := Definition{ID: "w", Tasks: []TaskDefinition{task("a"), task("b"), task("join", "a", "b")}}
	g, err := NewGraph(d)
	if err != nil {
		t.Fatal(err)
	}
	s := newScheduler(g, d, "id")
	s.limit = 2
	for range 2 {
		if _, err := s.next(); err != nil {
			t.Fatal(err)
		}
	}
	if err := s.complete(0, nil); err != nil {
		t.Fatal(err)
	}
	if s.complete(0, nil) == nil || s.remaining[2] != 1 || s.active != 1 {
		t.Fatal("duplicate completion released join")
	}
	if _, err := s.next(); err == nil {
		t.Fatal("dispatched from empty queue")
	}
}
