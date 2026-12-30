package workflow

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"sync"
)

// Handler runs one task synchronously. Long-running handlers should observe ctx.
type Handler func(ctx context.Context, task TaskDefinition) error

// Engine maps task types to handlers. Configure it before calling Run.
type Engine map[string]Handler

// Run validates the whole definition before dispatch. Invalid input returns
// no execution. Failure or cancellation returns the terminal run and its error.
func (e Engine) Run(ctx context.Context, id string, d Definition) (*Execution, error) {
	if strings.TrimSpace(id) == "" {
		return nil, fmt.Errorf("empty execution ID")
	}
	g, err := e.validate(d)
	if err != nil {
		return nil, err
	}
	s := newScheduler(g, d, id)
	return s.run, e.execute(ctx, d, s, nil)
}

func (e Engine) validate(d Definition) (*Graph, error) {
	g, err := NewGraph(d)
	if err != nil {
		return nil, err
	}
	for _, task := range d.Tasks {
		if e[task.Type] == nil {
			return nil, fmt.Errorf("task %q: no handler for type %q", task.ID, task.Type)
		}
	}

	return g, nil
}

// execute runs with the manager lock held for state transitions only.
// A synchronous Run owns its state exclusively and needs no lock.
func (e Engine) execute(ctx context.Context, d Definition, s *scheduler, mu *sync.RWMutex) error {
	for s.run.Status == WorkflowRunning {
		if err := ctx.Err(); err != nil {
			return s.stop(err, true)
		}
		i, err := s.next()
		if err != nil {
			return err
		}
		if mu != nil {
			mu.Unlock()
		}
		task := d.Tasks[i]
		task.DependsOn = slices.Clone(task.DependsOn)
		failure := e[task.Type](ctx, task)
		if mu != nil {
			mu.Lock()
		}
		// Cancellation observed on return takes precedence over the handler result.
		if err := ctx.Err(); err != nil {
			return s.stop(err, true)
		}
		if err := s.complete(i, failure); err != nil {
			return err
		}
	}
	return nil
}
