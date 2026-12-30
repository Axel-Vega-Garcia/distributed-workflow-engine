package workflow

import (
	"context"
	"fmt"
	"slices"
	"strings"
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
	g, err := NewGraph(d)
	if err != nil {
		return nil, err
	}
	for _, task := range d.Tasks {
		if e[task.Type] == nil {
			return nil, fmt.Errorf("task %q: no handler for type %q", task.ID, task.Type)
		}
	}

	s := newScheduler(g, d, id)
	for s.run.Status == WorkflowRunning {
		if err := ctx.Err(); err != nil {
			return s.run, s.stop(err, true)
		}
		i, err := s.next()
		if err != nil {
			return s.run, err
		}
		task := d.Tasks[i]
		task.DependsOn = slices.Clone(task.DependsOn)
		failure := e[task.Type](ctx, task)
		// Cancellation observed on return takes precedence over the handler result.
		if err := ctx.Err(); err != nil {
			return s.run, s.stop(err, true)
		}
		if err := s.complete(i, failure); err != nil {
			return s.run, err
		}
	}
	return s.run, nil
}
