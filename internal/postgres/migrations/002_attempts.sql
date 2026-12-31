-- The per-task attempt number is also the ownership fence on the wire.
ALTER TABLE task_definitions
    ADD COLUMN retry jsonb NOT NULL DEFAULT '{}',
    ADD COLUMN timeout_ms integer NOT NULL DEFAULT 0 CHECK (timeout_ms BETWEEN 0 AND 3600000);

ALTER TABLE task_executions
    DROP CONSTRAINT task_executions_status_check,
    ADD CHECK (status IN ('pending','ready','waiting','assigned','running','succeeded',
                          'failed','canceled','lost','skipped','retry_wait')),
    ADD COLUMN attempt_no integer NOT NULL DEFAULT 0 CHECK (attempt_no >= 0),
    ADD COLUMN next_attempt_at timestamptz,
    ADD CHECK ((status='retry_wait') = (next_attempt_at IS NOT NULL));

ALTER TABLE assignments
    DROP CONSTRAINT assignments_execution_id_task_id_key,
    ADD COLUMN attempt_no integer NOT NULL DEFAULT 1 CHECK (attempt_no > 0),
    ADD COLUMN lease_until timestamptz,
    ADD COLUMN retryable boolean NOT NULL DEFAULT false,
    ADD COLUMN retry_at timestamptz,
    ADD UNIQUE (execution_id, task_id, attempt_no);

-- Old remote IDs remain unchanged. Local runs previously had no assignment ID.
INSERT INTO assignments(id,execution_id,task_id,worker_id,session_id,assigned_at,
                        started_at,finished_at,status,error_message)
SELECT 'legacy:' || s.execution_id || ':' || s.task_id, s.execution_id, s.task_id,
       '', '', s.started_at, s.started_at, s.finished_at, s.status, s.error_message
FROM task_executions s JOIN executions e ON e.id=s.execution_id
WHERE NOT e.distributed AND s.started_at IS NOT NULL;

UPDATE task_executions s SET attempt_no=1 FROM assignments a
WHERE s.execution_id=a.execution_id AND s.task_id=a.task_id;
CREATE UNIQUE INDEX one_active_attempt ON assignments(execution_id, task_id)
    WHERE status IN ('assigned','running');
