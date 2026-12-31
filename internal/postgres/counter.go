package postgres

import (
	"context"
	"errors"
	"github.com/Axel-Vega-Garcia/distributed-workflow-engine/internal/telemetry"

	"github.com/Axel-Vega-Garcia/distributed-workflow-engine/internal/workflow"
	"github.com/jackc/pgx/v5"
)

// Increment serializes deliveries of one operation on the current claim.
// Read committed gives a waiter a fresh view of the receipt after the lock.
// The counter, receipt and attempt observation commit or roll back together.
func (s *Store) Increment(q workflow.CounterRequest) (workflow.CounterResult, error) {
	defer telemetry.Timer(telemetry.Effect)()
	var result workflow.CounterResult
	if q.IdempotencyKey != workflow.CounterKey(q.ExecutionID, q.TaskID) {
		return result, workflow.ErrCounterConflict
	}
	err := s.write(func(ctx context.Context, tx pgx.Tx) error {
		var name string
		err := tx.QueryRow(ctx, `SELECT d.name
 FROM executions e
 JOIN task_executions t ON t.execution_id=e.id
 JOIN task_definitions d USING (execution_id,task_id)
 JOIN assignments a USING (execution_id,task_id,attempt_no)
 WHERE e.id=$1 AND t.task_id=$2 AND a.id=$3 AND a.worker_id=$4
   AND a.session_id=$5 AND a.attempt_no=$6 AND d.task_type='increment'
   AND e.distributed AND e.status='running' AND e.cancel_requested_at IS NULL
   AND e.error_message='' AND t.status='running' AND a.status='running'
   AND a.lease_until > clock_timestamp()
 FOR UPDATE OF e,t,a`, q.ExecutionID, q.TaskID, q.AssignmentID, q.WorkerID, q.SessionID, q.Fence).Scan(&name)
		if errors.Is(err, pgx.ErrNoRows) {
			return workflow.ErrNotOwner
		}
		if err != nil {
			return err
		}
		if name != q.Counter {
			return workflow.ErrCounterConflict
		}

		var stored string
		err = tx.QueryRow(ctx, "SELECT counter,result FROM counter_operations WHERE idempotency_key=$1", q.IdempotencyKey).Scan(&stored, &result.Value)
		switch {
		case err == nil:
			if stored != name {
				return workflow.ErrCounterConflict
			}
			result.Replayed = true
		case errors.Is(err, pgx.ErrNoRows):
			err = tx.QueryRow(ctx, `INSERT INTO counters(name,value) VALUES ($1,1)
 ON CONFLICT (name) DO UPDATE SET value=counters.value+1 RETURNING value`, name).Scan(&result.Value)
			if err != nil {
				return err
			}
			_, err = tx.Exec(ctx, `INSERT INTO counter_operations
 (idempotency_key,execution_id,task_id,counter,result,assignment_id)
 VALUES ($1,$2,$3,$4,$5,$6)`, q.IdempotencyKey, q.ExecutionID, q.TaskID, name, result.Value, q.AssignmentID)
			if err != nil {
				return err
			}
		default:
			return err
		}
		// Recheck expiration after any row lock waits. Preserve the first
		// response seen on each attempt even if that attempt repeats the RPC.
		tag, err := tx.Exec(ctx, `UPDATE assignments SET counter_result=$1,
 counter_replayed=COALESCE(counter_replayed,$2) WHERE id=$3 AND lease_until>clock_timestamp()`,
			result.Value, result.Replayed, q.AssignmentID)
		if err != nil {
			return err
		}
		if tag.RowsAffected() != 1 {
			return workflow.ErrNotOwner
		}
		return nil
	})
	if err != nil {
		return workflow.CounterResult{}, err
	}
	if result.Replayed {
		telemetry.Suppressed.Inc()
	}
	return result, nil
}
