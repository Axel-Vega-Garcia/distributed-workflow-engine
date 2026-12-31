package workflow

import (
	"context"
	"errors"
	"time"
)

// Dispatcher reports reservation and start, in order, then returns exactly
// one outcome. It must never resubmit a task after an uncertain result.
type Dispatcher interface {
	Dispatch(context.Context, string, TaskDefinition, func(Assignment) error) error
}

type Assignment struct {
	WorkerID, SessionID, ID string
	Started                 bool
}

var ErrLost = errors.New("assignment lost; execution outcome uncertain")

func dispatch(ctx context.Context, remote Dispatcher, execution string, task TaskDefinition, i int, events chan<- result) result {
	assigned := false
	err := remote.Dispatch(ctx, execution, task, func(a Assignment) error {
		if a.Started {
			events <- result{index: i, progress: &a}
			return nil
		}
		// Reservation is not permission to send. Wait for the owner's
		// transaction, or release the unsent reservation on cancellation.
		ack := make(chan error, 1)
		events <- result{index: i, progress: &a, ack: ack}
		select {
		case err := <-ack:
			assigned = err == nil
			return err
		case <-ctx.Done():
			return ctx.Err()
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
	t := &s.run.Tasks[i]
	if !a.Started && t.Status == TaskWaiting {
		t.WorkerID = a.WorkerID
		t.SessionID = a.SessionID
		t.AssignmentID = a.ID
		t.AssignedAt = time.Now()
		t.Status = TaskAssigned
	} else if a.Started && t.Status == TaskAssigned && t.AssignmentID == a.ID {
		t.StartedAt = time.Now()
		t.Status = TaskRunning
	}
}
