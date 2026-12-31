package workflow

import (
	"context"
	"errors"
	"time"
)

// Dispatcher reports reservation and start, in order, then returns exactly
// one outcome. It must never resubmit a task after an uncertain result.
type Dispatcher interface {
	Dispatch(context.Context, string, TaskDefinition, uint32, func(Assignment) error) error
}

type Assignment struct {
	WorkerID, SessionID, ID string
	Started, Renewal        bool
	LeaseUntil              time.Time
	Fence                   uint32
}

var ErrLost = errors.New("assignment lost; execution outcome uncertain")

func dispatch(ctx context.Context, remote Dispatcher, execution string, task TaskDefinition, fence uint32, i int, events chan<- result, ownerDone <-chan struct{}) result {
	assigned := false
	err := remote.Dispatch(ctx, execution, task, fence, func(a Assignment) error {
		// The owner keeps processing progress during cancellation. Abandon
		// an acknowledgment only if the owner actually stopped receiving.
		ack := make(chan error, 1)
		events <- result{index: i, progress: &a, ack: ack}
		select {
		case err := <-ack:
			assigned = assigned || err == nil
			return err
		case <-ownerDone:
			return ErrStorage
		}
	})
	status := TaskSucceeded
	switch {
	case errors.Is(err, ErrLost):
		status = TaskLost
	case err != nil && ctx.Err() != nil && errors.Is(err, ctx.Err()):
		status = TaskCanceled
		if !assigned {
			status = TaskSkipped
			err = nil
		}
	case err != nil:
		status = TaskFailed
	}
	return result{index: i, status: status, err: err}
}

// Only the scheduling owner applies these events to the public snapshot.
func (s *scheduler) progress(i int, a Assignment) {
	s.touch(i)
	t := &s.run.Tasks[i]
	if !a.Started && t.Status == TaskWaiting {
		t.Attempt = Attempt{Number: a.Fence, Outcome: TaskAssigned, LeaseUntil: a.LeaseUntil.UTC()}
		t.WorkerID = a.WorkerID
		t.SessionID = a.SessionID
		t.AssignmentID = a.ID
		t.AssignedAt = time.Now()
		t.Status = TaskAssigned
	} else if a.Renewal && t.Status == TaskRunning && t.AssignmentID == a.ID && t.Number == a.Fence {
		t.LeaseUntil = a.LeaseUntil.UTC()
	} else if a.Started && t.Status == TaskAssigned && t.AssignmentID == a.ID && t.Number == a.Fence {
		t.Outcome = TaskRunning
		t.StartedAt = time.Now()
		t.Status = TaskRunning
	}
}
