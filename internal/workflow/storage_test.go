package workflow

import (
	"slices"
	"testing"
	"time"
)

func TestResumeRebuildsRemainingPrerequisites(t *testing.T) {
	d := Definition{ID: "join", Tasks: []TaskDefinition{
		{ID: "end", DependsOn: []string{"a", "b"}}, {ID: "a"}, {ID: "b"},
	}}
	g, err := NewGraph(d)
	if err != nil {
		t.Fatal(err)
	}
	r := d.NewExecution("run", time.Now())
	r.Status = WorkflowRunning
	r.Tasks[1].Status, r.Tasks[1].FinishedAt = TaskSucceeded, time.Now()
	original := r.Tasks[1]
	r.Tasks[2].Status = TaskWaiting
	s := resume(g, &r, d.Tasks)
	if !slices.Equal(s.ready, []int{2}) || s.remaining[0] != 1 || r.Tasks[1] != original {
		t.Fatal(r, s.ready)
	}
	s.limit = 1
	i, err := s.next()
	if err != nil || i != 2 {
		t.Fatal(i, err)
	}
	if err := s.complete(i, nil); err != nil || !slices.Equal(s.ready, []int{0}) {
		t.Fatal(err, s.ready)
	}
}

func TestResumeStopsUncertainOrCanceledRuns(t *testing.T) {
	d := Definition{ID: "stop", Tasks: []TaskDefinition{{ID: "a"}, {ID: "b"}, {ID: "c", DependsOn: []string{"b"}}}}
	g, err := NewGraph(d)
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		status   TaskStatus
		canceled bool
		task     TaskStatus
		run      WorkflowStatus
	}{
		{TaskAssigned, false, TaskLost, WorkflowFailed},
		{TaskRunning, false, TaskLost, WorkflowFailed},
		{TaskRunning, true, TaskLost, WorkflowCanceled},
		{TaskWaiting, true, TaskSkipped, WorkflowCanceled},
	} {
		t.Run(string(tc.status)+"-"+string(tc.run), func(t *testing.T) {
			r := d.NewExecution("run", time.Now())
			r.Status = WorkflowRunning
			if tc.canceled {
				r.CancelRequestedAt = time.Now()
			}
			r.Tasks[0].Status = tc.status
			r.Tasks[1].Status = TaskWaiting
			s := resume(g, &r, d.Tasks)
			if len(s.ready) != 0 || r.Status != tc.run || r.FinishedAt.IsZero() || r.Tasks[0].Status != tc.task || r.Tasks[1].Status != TaskSkipped || r.Tasks[2].Status != TaskSkipped {
				t.Fatal(r)
			}
		})
	}
}
