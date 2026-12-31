package workflow

import (
	"context"
	"errors"
	"fmt"
	"github.com/Axel-Vega-Garcia/distributed-workflow-engine/internal/telemetry"
	"maps"
	"slices"
	"strings"
	"sync"
	"time"
)

// Handler runs one task synchronously. Long-running handlers should observe ctx.
type Handler func(ctx context.Context, task TaskDefinition) error

// Engine maps task types to handlers. Configure it before calling Run.
type Engine map[string]Handler

// Run validates the whole definition before dispatch. Invalid input returns
// no execution. Failure or cancellation returns the terminal run and its error.
func (e Engine) Run(ctx context.Context, id string, d Definition) (*Execution, error) {
	return e.RunWithWorkers(ctx, id, d, 1)
}

// RunWithWorkers runs a validated workflow with at most workers simultaneous handlers.
func (e Engine) RunWithWorkers(ctx context.Context, id string, d Definition, workers int) (*Execution, error) {
	if workers < 1 {
		return nil, fmt.Errorf("workers must be positive")
	}
	if strings.TrimSpace(id) == "" {
		return nil, fmt.Errorf("empty execution ID")
	}
	g, err := e.validate(d, false)
	if err != nil {
		return nil, err
	}
	s := newScheduler(g, d, id)
	return s.run, e.execute(ctx, d, s, workers, nil)
}

func (e Engine) validate(d Definition, counters bool) (*Graph, error) {
	// PostgreSQL text columns cannot represent NUL. Reject invalid input
	// before admission so it cannot trigger a durable storage failure.
	if strings.ContainsRune(d.ID, 0) || strings.ContainsRune(d.Name, 0) {
		return nil, errors.New("workflow ID and name cannot contain NUL")
	}
	g, err := NewGraph(d)
	if err != nil {
		return nil, err
	}
	for _, task := range d.Tasks {
		if strings.ContainsRune(task.ID, 0) || strings.ContainsRune(task.Name, 0) || strings.ContainsRune(task.Type, 0) {
			return nil, errors.New("task ID, name and type cannot contain NUL")
		}
		if err := task.validatePolicy(); err != nil {
			return nil, err
		}
		if task.DurationMS > 5000 || (task.DurationMS != 0 && task.Type != "work") {
			return nil, fmt.Errorf("task %q: duration_ms is only supported for work and cannot exceed 5000", task.ID)
		}
		if task.Type == Increment {
			if !counters {
				return nil, errors.New("increment requires distributed PostgreSQL mode")
			}
			if strings.TrimSpace(task.Name) == "" || len(task.Name) > 128 || len(task.ID) > 512 {
				return nil, fmt.Errorf("increment requires a nonblank counter name of at most 128 bytes and task ID of at most 512 bytes")
			}
		} else if e[task.Type] == nil {
			return nil, fmt.Errorf("task %q: no handler for type %q", task.ID, task.Type)
		}
	}

	return g, nil
}

type result struct {
	index    int
	status   TaskStatus
	err      error
	progress *Assignment
	ack      chan error
}

func (e Engine) invoke(ctx context.Context, d Definition, i int) result {
	task := d.Tasks[i]
	task.DependsOn = slices.Clone(task.DependsOn)
	if ctx.Err() != nil {
		return result{index: i, status: TaskSkipped}
	}
	handlerCtx := ctx
	if task.TimeoutMS > 0 {
		var cancel context.CancelFunc
		handlerCtx, cancel = context.WithTimeout(ctx, time.Duration(task.TimeoutMS)*time.Millisecond)
		defer cancel()
	}
	err := e[task.Type](handlerCtx, task)
	if handlerCtx.Err() == context.DeadlineExceeded && ctx.Err() == nil {
		return result{index: i, status: TaskFailed, err: ErrTimeout}
	}
	if canceled := ctx.Err(); canceled != nil && (err == nil || errors.Is(err, canceled)) {
		return result{index: i, status: TaskCanceled, err: canceled}
	}
	if err != nil {
		return result{index: i, status: TaskFailed, err: err}
	}
	return result{index: i, status: TaskSucceeded}
}

// execute has a single scheduling owner. Managed calls enter and leave with
// the run lock held. Handler calls and waits for results never hold the lock.
func (e Engine) execute(ctx context.Context, d Definition, s *scheduler, workers int, mu *sync.RWMutex) error {
	s.limit = min(workers, len(d.Tasks))
	if s.limit == 1 && s.dispatcher == nil && s.journal == nil && !slices.ContainsFunc(d.Tasks, func(t TaskDefinition) bool { return t.Retry.MaxAttempts > 1 }) {
		return e.sequential(ctx, d, s, mu)
	}
	poolCtx, cancel := context.WithCancel(ctx)
	executionID := s.run.ID
	// Every job occupies one slot through result consumption. Both channels
	// therefore have room for every outstanding job, including during drain.
	type job struct {
		i     int
		fence uint32
	}
	jobs := make(chan job, s.limit)
	eventsPerClaim := 1
	var ownerDone chan struct{}
	if s.dispatcher != nil {
		ownerDone = make(chan struct{})
		eventsPerClaim = 3 // assigned, started, terminal
	}
	results := make(chan result, eventsPerClaim*s.limit)
	var wg sync.WaitGroup
	wg.Add(s.limit)
	for range s.limit {
		go func() {
			defer wg.Done()
			for j := range jobs {
				i := j.i
				if s.dispatcher == nil {
					results <- e.invoke(poolCtx, d, i)
				} else {
					results <- dispatch(poolCtx, s.dispatcher, executionID, d.Tasks[i], j.fence, i, results, ownerDone)
				}
			}
		}()
	}
	// Even if a commit fails, cancel outstanding calls and wait outside the
	// run lock. Release pending acknowledgments before joining dispatchers.
	defer func() {
		cancel()
		if ownerDone != nil {
			close(ownerDone)
		}
		close(jobs)
		if s.journal != nil && s.journal.manager.StorageFailed() && mu != nil {
			mu.Unlock()
			defer mu.Lock()
		}
		wg.Wait()
	}()
	done := ctx.Done()
	for s.run.Status == WorkflowRunning {
		if s.cause == nil && ctx.Err() != nil {
			s.stop(ctx.Err(), true)
			if err := s.persist(); err != nil {
				return err
			}
		}
		next, changed := s.wake(time.Now())
		if changed {
			if err := s.persist(); err != nil {
				return err
			}
		}
		// Only dispatch into free slots. Never wait for another result
		// when both the queue and the set of running tasks are empty.
		for s.active < s.limit && len(s.ready) > 0 && ctx.Err() == nil {
			i, err := s.next()
			if err != nil {
				s.stop(err, false)
				break
			}
			if err := s.persist(); err != nil {
				return err
			}
			jobs <- job{i, s.run.Tasks[i].Number + 1}
		}
		if s.active == 0 && len(s.delayed) == 0 {
			// A validated DAG always has a ready or active task unless it
			// has finished or cancellation interrupted dispatch.
			if s.cause == nil {
				s.stop(ctx.Err(), true)
				if err := s.persist(); err != nil {
					return err
				}
			}
			break
		}
		if s.cause != nil {
			cancel()
			done = nil
		}
		if mu != nil {
			mu.Unlock()
		}
		var timer <-chan time.Time
		if !next.IsZero() {
			timer = time.After(time.Until(next))
		}
		var r result
		select {
		case <-timer:
			if mu != nil {
				mu.Lock()
			}
			continue
		case r = <-results:
		case <-done:
			if mu != nil {
				mu.Lock()
			}
			continue
		}
		if mu != nil {
			mu.Lock()
		}
		// Process queued results before refilling slots. The first observed
		// failure stops dispatch and cancels siblings, even during this batch.
	drain:
		for {
			if ctx.Err() != nil && s.cause == nil {
				s.stop(ctx.Err(), true)
			}
			if err := s.apply(r); err != nil {
				return err
			}
			if s.cause != nil {
				cancel()
			}
			select {
			case r = <-results:
			default:
				break drain
			}
		}
	}
	return s.cause
}

// A lease can expire while a completion waits for the writer. If PostgreSQL
// rejects it, restore the scheduler's private counters as well as the journal
// snapshot before recording the loss. No successor has been dispatched.
func (s *scheduler) apply(r result) error {
	if r.progress != nil {
		s.progress(r.index, *r.progress)
		err := s.persist()
		if err == nil && r.progress.Renewal {
			telemetry.Renewed.Inc()
		}
		r.ack <- err
		if errors.Is(err, ErrLeaseExpired) {
			return nil
		}
		return err
	}
	before := *s
	if s.dispatcher != nil && s.journal != nil {
		before.remaining = slices.Clone(s.remaining)
		before.delayed = maps.Clone(s.delayed)
	}
	s.record(r.index, r.status, r.err)
	err := s.persist()
	if errors.Is(err, ErrLeaseExpired) {
		*s = before
		s.record(r.index, TaskLost, ErrLeaseExpired)
		return s.persist()
	}
	return err
}

// Keep the single-worker path inline to preserve the caller's context and
// avoid goroutine and channel overhead for sequential runs.
func (e Engine) sequential(ctx context.Context, d Definition, s *scheduler, mu *sync.RWMutex) error {
	for s.run.Status == WorkflowRunning {
		if err := ctx.Err(); err != nil {
			return s.stop(err, true)
		}
		i, err := s.next()
		if err != nil {
			return err
		}
		s.observe()
		if mu != nil {
			mu.Unlock()
		}
		r := e.invoke(ctx, d, i)
		if mu != nil {
			mu.Lock()
		}
		if err := ctx.Err(); err != nil {
			s.stop(err, true)
		}
		err = s.record(i, r.status, r.err)
		s.observe()
		if err != nil {
			return err
		}
	}
	return nil
}
