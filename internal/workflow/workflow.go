// Package workflow models reusable workflow definitions and individual runs.
package workflow

import "time"

// Definition describes the work shared by all executions of a workflow.
type Definition struct {
	ID    string           `json:"id"`
	Name  string           `json:"name"`
	Tasks []TaskDefinition `json:"tasks"`
}

// TaskDefinition identifies dependencies by task ID within the same definition.
type TaskDefinition struct {
	Retry      RetryPolicy `json:"retry,omitzero"`
	TimeoutMS  uint32      `json:"timeout_ms,omitempty"`
	ID         string      `json:"id"`
	Name       string      `json:"name"`
	Type       string      `json:"type"`
	DependsOn  []string    `json:"depends_on"`
	DurationMS uint32      `json:"duration_ms,omitempty"`
}

type TaskStatus string

const (
	TaskRetryWait TaskStatus = "retry_wait"
	TaskPending   TaskStatus = "pending"
	TaskReady     TaskStatus = "ready"
	TaskWaiting   TaskStatus = "waiting"
	TaskAssigned  TaskStatus = "assigned"
	TaskLost      TaskStatus = "lost"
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
	Revision          int64           `json:"-"`
	CancelRequestedAt time.Time       `json:"cancel_requested_at,omitzero"`
	ID                string          `json:"id"`
	WorkflowID        string          `json:"workflow_id"`
	Status            WorkflowStatus  `json:"status"`
	CreatedAt         time.Time       `json:"created_at"`
	StartedAt         time.Time       `json:"started_at"`
	FinishedAt        time.Time       `json:"finished_at"`
	ErrorMessage      string          `json:"error_message,omitempty"`
	Tasks             []TaskExecution `json:"tasks,omitempty"`
}

// TaskExecution is identified by the pair (WorkflowExecutionID, TaskID).
type TaskExecution struct {
	IdempotencyKey      string `json:"idempotency_key,omitempty"`
	WorkflowExecutionID string `json:"workflow_execution_id"`
	TaskID              string `json:"task_id"`
	Attempt
	NextAttemptAt time.Time  `json:"next_attempt_at,omitzero"`
	Status        TaskStatus `json:"status"`
	ReadyAt       time.Time  `json:"ready_at"`
	CreatedAt     time.Time  `json:"created_at"`
	StartedAt     time.Time  `json:"started_at"`
	FinishedAt    time.Time  `json:"finished_at"`
	ErrorMessage  string     `json:"error_message,omitempty"`
}

// Attempt is the latest ownership record. Number is also the per-task fence.
type Attempt struct {
	Exhausted    bool       `json:"-"`
	Number       uint32     `json:"attempt,omitempty"`
	AssignmentID string     `json:"assignment_id,omitempty"`
	WorkerID     string     `json:"worker_id,omitempty"`
	SessionID    string     `json:"session_id,omitempty"`
	AssignedAt   time.Time  `json:"assigned_at,omitzero"`
	LeaseUntil   time.Time  `json:"lease_until,omitzero"`
	Outcome      TaskStatus `json:"attempt_status,omitempty"`
	EndedAt      time.Time  `json:"attempt_finished_at,omitzero"`
	Failure      string     `json:"attempt_error,omitempty"`
	Retryable    bool       `json:"retryable,omitempty"`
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
		if task.Type == Increment {
			tasks[i].IdempotencyKey = CounterKey(id, task.ID)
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
