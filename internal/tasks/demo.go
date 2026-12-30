package tasks

import (
	"context"
	"errors"
	"time"

	"github.com/Axel-Vega-Garcia/distributed-workflow-engine/internal/workflow"
)

// DemoEngine exposes only fixed, local operations.
func DemoEngine() workflow.Engine {
	return workflow.Engine{
		"noop": func(context.Context, workflow.TaskDefinition) error { return nil },
		"fail": func(context.Context, workflow.TaskDefinition) error { return errors.New("intentional demo failure") },
		"work": func(ctx context.Context, task workflow.TaskDefinition) error {
			duration := time.Duration(task.DurationMS) * time.Millisecond
			if duration == 0 {
				duration = 5 * time.Second
			}
			timer := time.NewTimer(duration)
			defer timer.Stop()
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-timer.C:
				return nil
			}
		},
	}
}
