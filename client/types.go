package client

import "time"

// Wire types mirror the coordinator JSON contract independently of the engine.
type Definition struct {
	ID    string           `json:"id"`
	Name  string           `json:"name"`
	Tasks []TaskDefinition `json:"tasks"`
}

type TaskDefinition struct {
	Retry      RetryPolicy `json:"retry,omitzero"`
	TimeoutMS  uint32      `json:"timeout_ms,omitempty"`
	ID         string      `json:"id"`
	Name       string      `json:"name"`
	Type       string      `json:"type"`
	DependsOn  []string    `json:"depends_on"`
	DurationMS uint32      `json:"duration_ms,omitempty"`
}

type Execution struct {
	CancelRequestedAt time.Time       `json:"cancel_requested_at,omitzero"`
	ID                string          `json:"id"`
	WorkflowID        string          `json:"workflow_id"`
	Status            Status          `json:"status"`
	CreatedAt         time.Time       `json:"created_at"`
	StartedAt         time.Time       `json:"started_at"`
	FinishedAt        time.Time       `json:"finished_at"`
	ErrorMessage      string          `json:"error_message,omitempty"`
	Tasks             []TaskExecution `json:"tasks,omitempty"`
}

type TaskExecution struct {
	IdempotencyKey      string `json:"idempotency_key,omitempty"`
	WorkflowExecutionID string `json:"workflow_execution_id"`
	TaskID              string `json:"task_id"`
	Attempt
	NextAttemptAt time.Time `json:"next_attempt_at,omitzero"`
	Status        string    `json:"status"`
	ReadyAt       time.Time `json:"ready_at"`
	CreatedAt     time.Time `json:"created_at"`
	StartedAt     time.Time `json:"started_at"`
	FinishedAt    time.Time `json:"finished_at"`
	ErrorMessage  string    `json:"error_message,omitempty"`
}

type Attempt struct {
	Number       uint32    `json:"attempt,omitempty"`
	AssignmentID string    `json:"assignment_id,omitempty"`
	WorkerID     string    `json:"worker_id,omitempty"`
	SessionID    string    `json:"session_id,omitempty"`
	AssignedAt   time.Time `json:"assigned_at,omitzero"`
	LeaseUntil   time.Time `json:"lease_until,omitzero"`
	Outcome      string    `json:"attempt_status,omitempty"`
	EndedAt      time.Time `json:"attempt_finished_at,omitzero"`
	Failure      string    `json:"attempt_error,omitempty"`
	Retryable    bool      `json:"retryable,omitempty"`
}

type RetryPolicy struct {
	MaxAttempts uint32 `json:"max_attempts,omitempty"`
	InitialMS   uint32 `json:"initial_delay_ms,omitempty"`
	MaxMS       uint32 `json:"max_delay_ms,omitempty"`
	Jitter      uint32 `json:"jitter_percent,omitempty"`
	Failures    bool   `json:"retry_failures,omitempty"`
	Uncertain   bool   `json:"retry_uncertain,omitempty"`
}

type WorkerInfo struct {
	LastHeartbeat time.Time        `json:"last_heartbeat"`
	LastSeen      time.Time        `json:"last_seen"`
	ID            string           `json:"id"`
	SessionID     string           `json:"session_id"`
	Types         []string         `json:"task_types"`
	Capacity      uint32           `json:"capacity"`
	Assignments   []AssignmentInfo `json:"assignments"`
}

type AssignmentInfo struct {
	ID          string `json:"assignment_id"`
	ExecutionID string `json:"execution_id"`
	TaskID      string `json:"task_id"`
	Started     bool   `json:"started"`
	Canceling   bool   `json:"cancel_requested"`
}
