package workflow

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"
)

func TestRunOrder(t *testing.T) {
	for _, tc := range []struct {
		name  string
		tasks []TaskDefinition
		want  []string
	}{
		{"single", []TaskDefinition{task("x")}, []string{"x"}},
		{"chain", []TaskDefinition{task("c", "b"), task("b", "a"), task("a")}, []string{"a", "b", "c"}},
		{"independent", []TaskDefinition{task("z"), task("a")}, []string{"z", "a"}},
		{"fork and join", []TaskDefinition{task("end", "x", "y"), task("y", "start"), task("x", "start"), task("start")}, []string{"start", "y", "x", "end"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			d := Definition{ID: "w", Tasks: tc.tasks}
			for i := range d.Tasks {
				d.Tasks[i].Type = "record"
			}
			var calls []string
			engine := Engine{"record": func(_ context.Context, task TaskDefinition) error {
				calls = append(calls, task.ID)
				if len(task.DependsOn) > 0 {
					task.DependsOn[0] = "mutated"
				}
				return nil
			}}
			for _, id := range []string{"one", "two"} {
				calls = nil
				run, err := engine.Run(context.Background(), id, d)
				if err != nil {
					t.Fatal(err)
				}
				if !slices.Equal(calls, tc.want) {
					t.Fatalf("calls %v, want %v", calls, tc.want)
				}
				if run.ID != id || run.Status != WorkflowSucceeded || run.ErrorMessage != "" || run.CreatedAt.IsZero() || run.StartedAt.Before(run.CreatedAt) || run.FinishedAt.Before(run.StartedAt) {
					t.Fatalf("bad result: %+v", run)
				}
				for _, task := range run.Tasks {
					if task.Status != TaskSucceeded || task.StartedAt.Before(run.StartedAt) || task.FinishedAt.Before(task.StartedAt) || task.FinishedAt.After(run.FinishedAt) {
						t.Fatalf("bad task: %+v", task)
					}
				}
			}
		})
	}
}

func TestRunPreflight(t *testing.T) {
	engine := Engine{"ok": func(context.Context, TaskDefinition) error { t.Fatal("handler ran before validation"); return nil }, "nil": nil}
	for _, tc := range []struct{ id, kind, dep, want string }{
		{"", "ok", "a", "empty execution ID"},
		{"run", "ok", "b", "itself"},
		{"run", "missing", "a", "no handler"},
		{"run", "nil", "a", "no handler"},
	} {
		d := Definition{ID: "w", Tasks: []TaskDefinition{{ID: "a", Type: "ok"}, {ID: "b", Type: tc.kind, DependsOn: []string{tc.dep}}}}
		run, err := engine.Run(context.Background(), tc.id, d)
		if run != nil || err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Fatalf("%+v: run=%v err=%v", tc, run, err)
		}
	}
}

func TestRunFailFast(t *testing.T) {
	failure := errors.New("bad input")
	d := Definition{ID: "w", Tasks: []TaskDefinition{
		{ID: "start", Type: "ok"},
		{ID: "bad", Type: "fail", DependsOn: []string{"start"}},
		{ID: "sibling", Type: "never", DependsOn: []string{"start"}},
		{ID: "child", Type: "never", DependsOn: []string{"bad"}},
	}}
	engine := Engine{
		"ok":    func(context.Context, TaskDefinition) error { return nil },
		"fail":  func(context.Context, TaskDefinition) error { return failure },
		"never": func(context.Context, TaskDefinition) error { t.Fatal("ran after failure"); return nil },
	}
	run, err := engine.Run(context.Background(), "id", d)
	if !errors.Is(err, failure) || run.Status != WorkflowFailed || run.ErrorMessage != err.Error() || !strings.Contains(err.Error(), "bad") {
		t.Fatalf("run=%+v err=%v", run, err)
	}
	if run.Tasks[0].Status != TaskSucceeded || run.Tasks[1].Status != TaskFailed || run.Tasks[1].ErrorMessage != failure.Error() || run.Tasks[1].StartedAt.IsZero() || run.FinishedAt.Before(run.Tasks[1].StartedAt) || !run.Tasks[1].FinishedAt.Equal(run.FinishedAt) {
		t.Fatalf("bad failure state: %+v", run)
	}
	for _, skipped := range run.Tasks[2:] {
		if skipped.Status != TaskSkipped || !skipped.StartedAt.IsZero() || !skipped.FinishedAt.Equal(run.FinishedAt) {
			t.Fatalf("bad skipped task: %+v", skipped)
		}
	}
}

func TestRunCancellation(t *testing.T) {
	for _, when := range []string{"before", "during"} {
		t.Run(when, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			if when == "before" {
				cancel()
			}
			d := Definition{ID: "w", Tasks: []TaskDefinition{{ID: "a", Type: "cancel"}, {ID: "b", Type: "cancel"}}}
			engine := Engine{"cancel": func(got context.Context, task TaskDefinition) error {
				if when == "before" || task.ID != "a" || got != ctx {
					t.Fatal("unexpected dispatch")
				}
				cancel()
				return nil
			}}
			run, err := engine.Run(ctx, "run", d)
			if !errors.Is(err, context.Canceled) || run.Status != WorkflowCanceled || run.FinishedAt.IsZero() || run.Tasks[1].Status != TaskSkipped {
				t.Fatalf("run=%+v err=%v", run, err)
			}
			first := run.Tasks[0]
			if when == "before" && (first.Status != TaskSkipped || !first.StartedAt.IsZero()) {
				t.Fatalf("unexpected start: %+v", first)
			}
			if when == "during" && (first.Status != TaskCanceled || first.StartedAt.IsZero() || first.FinishedAt.IsZero() || first.ErrorMessage != context.Canceled.Error()) {
				t.Fatalf("bad cancellation: %+v", first)
			}
		})
	}
}
