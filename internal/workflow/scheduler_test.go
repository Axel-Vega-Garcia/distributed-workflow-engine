package workflow

import (
	"context"
	"testing"
)

func TestSchedulerTransitions(t *testing.T) {
	d := Definition{ID: "join", Tasks: []TaskDefinition{task("a"), task("b"), task("c", "a", "b")}}
	g, err := NewGraph(d)
	if err != nil {
		t.Fatal(err)
	}
	s := newScheduler(g, d, "first")
	other := newScheduler(g, d, "second")
	if s.run.Status != WorkflowRunning || s.run.Tasks[0].Status != TaskReady || s.run.Tasks[1].Status != TaskReady || s.run.Tasks[2].Status != TaskPending {
		t.Fatalf("bad initial state: %+v", s.run)
	}
	if s.complete(0, nil) == nil {
		t.Fatal("completed unclaimed task")
	}
	for i := 0; i < 3; i++ {
		index, err := s.next()
		if err != nil || index != i || s.run.Tasks[i].Status != TaskRunning {
			t.Fatalf("claim %d: index=%d err=%v", i, index, err)
		}
		if _, err := s.next(); err == nil {
			t.Fatal("second claim while running")
		}
		if s.complete((i+1)%3, nil) == nil {
			t.Fatal("accepted wrong completion")
		}
		if err := s.complete(index, nil); err != nil {
			t.Fatal(err)
		}
		if s.complete(index, nil) == nil {
			t.Fatal("accepted duplicate completion")
		}
		if i == 0 && (s.remaining[2] != 1 || s.run.Tasks[2].Status != TaskPending) {
			t.Fatal("merge released early")
		}
		if i == 1 && (s.remaining[2] != 0 || s.run.Tasks[2].Status != TaskReady) {
			t.Fatal("merge not released")
		}
	}
	if _, err := s.next(); err == nil {
		t.Fatal("dispatched after success")
	}
	if s.stop(context.Canceled, true) == nil || s.run.Status != WorkflowSucceeded {
		t.Fatal("changed terminal state")
	}
	if other.remaining[2] != 2 || other.run.Tasks[0].Status != TaskReady || other.run.Tasks[2].Status != TaskPending {
		t.Fatal("progress leaked into second scheduler")
	}
}
