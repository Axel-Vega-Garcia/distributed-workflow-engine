package coordinator

import (
	"github.com/Axel-Vega-Garcia/distributed-workflow-engine/internal/tasks"
	"github.com/Axel-Vega-Garcia/distributed-workflow-engine/internal/workflow"
)

const DefaultLimit = 4
const DefaultWorkers = 4

// DemoEngine uses the same handlers as the independent worker process.
func DemoEngine() workflow.Engine { return tasks.DemoEngine() }
