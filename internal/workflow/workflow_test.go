package workflow

import (
	"testing"
	"time"
)

func TestNewExecutionStartsPending(t *testing.T) {
	def := Definition{
		ID:   "report",
		Name: "Daily report",
		Tasks: []TaskDefinition{
			{ID: "build", Name: "Build report", Type: "generate"},
			{ID: "send", Name: "Send report", Type: "email", DependsOn: []string{"build"}},
		},
	}
	created := time.Date(2026, 1, 1, 9, 0, 0, 0, time.UTC)
	run := def.NewExecution("run-1", created)

	if run.ID != "run-1" || run.WorkflowID != def.ID {
		t.Errorf("expected run-1 for %s, got %+v", def.ID, run)
	}
	if run.Status != WorkflowPending || !run.CreatedAt.Equal(created) {
		t.Errorf("expected pending workflow created at %v, got %+v", created, run)
	}
	if !run.StartedAt.IsZero() || !run.FinishedAt.IsZero() || run.ErrorMessage != "" {
		t.Errorf("new workflow already has execution history: %+v", run)
	}
	if len(run.Tasks) != len(def.Tasks) {
		t.Fatalf("got %d task executions, want %d", len(run.Tasks), len(def.Tasks))
	}
	for i, task := range run.Tasks {
		want := TaskExecution{
			WorkflowExecutionID: run.ID,
			TaskID:              def.Tasks[i].ID,
			Status:              TaskPending,
			CreatedAt:           created,
		}
		if task != want {
			t.Errorf("task %d = %+v, want %+v", i, task, want)
		}
	}
}

func TestExecutionsHaveIndependentTaskState(t *testing.T) {
	def := Definition{ID: "report", Tasks: []TaskDefinition{{ID: "build"}}}
	created := time.Date(2026, 1, 1, 9, 0, 0, 0, time.UTC)
	first := def.NewExecution("run-1", created)
	second := def.NewExecution("run-2", created.Add(time.Hour))
	before := second.Tasks[0]
	if before.WorkflowExecutionID != "run-2" {
		t.Fatalf("task belongs to %q, want run-2", before.WorkflowExecutionID)
	}

	first.Tasks[0].Status = TaskFailed
	first.Tasks[0].ErrorMessage = "missing input"
	first.Tasks[0].FinishedAt = created.Add(time.Minute)

	if after := second.Tasks[0]; after != before {
		t.Errorf("failure in run-1 changed run-2 from %+v to %+v", before, after)
	}
}
