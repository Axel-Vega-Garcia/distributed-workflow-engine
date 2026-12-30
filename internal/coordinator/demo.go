package coordinator

import (
	"context"
	"errors"
	"time"

	"github.com/Axel-Vega-Garcia/distributed-workflow-engine/internal/workflow"
)

const DefaultLimit = 4
const DefaultWorkers = 4

// DemoEngine exposes only fixed, local operations.
func DemoEngine() workflow.Engine {
	return workflow.Engine{
		"noop": func(context.Context, workflow.TaskDefinition) error { return nil },
		"fail": func(context.Context, workflow.TaskDefinition) error { return errors.New("intentional demo failure") },
		"work": func(ctx context.Context, _ workflow.TaskDefinition) error {
			timer := time.NewTimer(5 * time.Second)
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
