// Package workflow models reusable workflow definitions and individual runs.
package workflow

import "time"

// Definition describes the work shared by all executions of a workflow.
type Definition struct {
	ID    string
	Name  string
	Tasks []TaskDefinition
}

// TaskDefinition identifies dependencies by task ID within the same definition.
type TaskDefinition struct {
	ID        string
	Name      string
	Type      string
	DependsOn []string
}

type TaskStatus string

const (
	TaskPending   TaskStatus = "pending"
	TaskReady     TaskStatus = "ready"
	TaskRunning   TaskStatus = "running"
	TaskSucceeded TaskStatus = "succeeded"
	TaskFailed    TaskStatus = "failed"
	TaskCanceled  TaskStatus = "canceled"
	TaskSkipped   TaskStatus = "skipped"
)

type WorkflowStatus string

const (
	WorkflowPending   WorkflowStatus = "pending"
	WorkflowRunning   WorkflowStatus = "running"
	WorkflowSucceeded WorkflowStatus = "succeeded"
	WorkflowFailed    WorkflowStatus = "failed"
	WorkflowCanceled  WorkflowStatus = "canceled"
)

// Execution holds the state of one workflow run. Start and finish times
// remain zero until the corresponding events occur.
type Execution struct {
	ID           string
	WorkflowID   string
	Status       WorkflowStatus
	CreatedAt    time.Time
	StartedAt    time.Time
	FinishedAt   time.Time
	ErrorMessage string
	Tasks        []TaskExecution
}

// TaskExecution is identified by the pair (WorkflowExecutionID, TaskID).
type TaskExecution struct {
	WorkflowExecutionID string
	TaskID              string
	Status              TaskStatus
	CreatedAt           time.Time
	StartedAt           time.Time
	FinishedAt          time.Time
	ErrorMessage        string
}

// NewExecution creates independent pending state for a caller-supplied run ID.
// It makes no scheduling decisions, even for tasks with no dependencies.
func (d Definition) NewExecution(id string, createdAt time.Time) Execution {
	tasks := make([]TaskExecution, len(d.Tasks))
	for i, task := range d.Tasks {
		tasks[i] = TaskExecution{
			WorkflowExecutionID: id,
			TaskID:              task.ID,
			Status:              TaskPending,
			CreatedAt:           createdAt,
		}
	}
	return Execution{
		ID:         id,
		WorkflowID: d.ID,
		Status:     WorkflowPending,
		CreatedAt:  createdAt,
		Tasks:      tasks,
	}
}
