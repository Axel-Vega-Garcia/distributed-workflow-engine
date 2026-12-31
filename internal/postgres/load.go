package postgres

import (
	"context"
	"time"

	"github.com/Axel-Vega-Garcia/distributed-workflow-engine/internal/workflow"
)

// One statement gives recovery a consistent view. Preserve declaration order,
// including forward references and the order of prerequisite IDs.
const loadSQL = `
 SELECT e.id,e.distributed,e.revision,e.status,e.created_at,e.started_at,e.finished_at,
 e.cancel_requested_at,e.error_message,d.workflow_id,d.name,
 t.task_id,t.name,t.task_type,t.duration_ms,t.retry,t.timeout_ms,
 ARRAY(SELECT prerequisite FROM dependencies p
       WHERE p.execution_id=e.id AND p.task_id=t.task_id ORDER BY p.position),
 s.status,s.created_at,s.ready_at,s.started_at,s.finished_at,s.error_message,s.attempt_no,s.next_attempt_at,
 a.lease_until,COALESCE(a.status,''),a.finished_at,COALESCE(a.error_message,''),COALESCE(a.retryable,false),
 COALESCE(a.id,''),COALESCE(a.session_id,''),COALESCE(a.worker_id,''),a.assigned_at
 FROM executions e
 JOIN workflow_definitions d ON d.execution_id=e.id
 JOIN task_definitions t ON t.execution_id=e.id
 JOIN task_executions s ON s.execution_id=e.id AND s.task_id=t.task_id
 LEFT JOIN assignments a ON a.execution_id=e.id AND a.task_id=t.task_id AND a.attempt_no=s.attempt_no
 ORDER BY e.created_at,e.id,t.position`

func timestamp(t *time.Time) time.Time {
	if t == nil {
		return time.Time{}
	}
	return t.UTC()
}

func (s *Store) Load() ([]workflow.StoredRun, error) {
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	rows, err := s.pool.Query(ctx, loadSQL)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []workflow.StoredRun
	for rows.Next() {
		var item workflow.StoredRun
		r, d := &item.Run, &item.Definition
		var td workflow.TaskDefinition
		var t workflow.TaskExecution
		var start, finish, cancelAt, ready, taskStart, taskFinish, assigned, due, lease, ended *time.Time
		if err := rows.Scan(&r.ID, &item.Distributed, &r.Revision, &r.Status, &r.CreatedAt, &start, &finish, &cancelAt, &r.ErrorMessage,
			&d.ID, &d.Name, &td.ID, &td.Name, &td.Type, &td.DurationMS, &td.Retry, &td.TimeoutMS, &td.DependsOn,
			&t.Status, &t.CreatedAt, &ready, &taskStart, &taskFinish, &t.ErrorMessage, &t.Number, &due, &lease, &t.Outcome, &ended, &t.Failure, &t.Retryable,
			&t.AssignmentID, &t.SessionID, &t.WorkerID, &assigned); err != nil {
			return nil, err
		}
		if len(out) == 0 || out[len(out)-1].Run.ID != r.ID {
			r.WorkflowID = d.ID
			r.StartedAt, r.FinishedAt, r.CancelRequestedAt = timestamp(start), timestamp(finish), timestamp(cancelAt)
			out = append(out, item)
		}
		t.WorkflowExecutionID, t.TaskID = r.ID, td.ID
		if td.Type == workflow.Increment {
			t.IdempotencyKey = workflow.CounterKey(r.ID, td.ID)
		}
		t.ReadyAt, t.StartedAt, t.FinishedAt, t.AssignedAt = timestamp(ready), timestamp(taskStart), timestamp(taskFinish), timestamp(assigned)
		t.NextAttemptAt, t.LeaseUntil, t.EndedAt = timestamp(due), timestamp(lease), timestamp(ended)
		current := &out[len(out)-1]
		current.Definition.Tasks = append(current.Definition.Tasks, td)
		current.Run.Tasks = append(current.Run.Tasks, t)
	}
	return out, rows.Err()
}
