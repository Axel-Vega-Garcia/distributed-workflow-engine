-- One counter increment operation per logical task in this version.
CREATE TABLE counters (
    name text PRIMARY KEY CHECK (octet_length(name) BETWEEN 1 AND 128),
    value bigint NOT NULL CHECK (value > 0)
);

CREATE TABLE counter_operations (
    idempotency_key text PRIMARY KEY,
    execution_id text NOT NULL,
    task_id text NOT NULL,
    counter text NOT NULL REFERENCES counters,
    result bigint NOT NULL CHECK (result > 0),
    assignment_id text NOT NULL REFERENCES assignments,
    committed_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    UNIQUE (execution_id, task_id),
    FOREIGN KEY (execution_id, task_id) REFERENCES task_executions
);

-- A worker may disappear after receiving a result and before reporting success.
ALTER TABLE assignments
    ADD COLUMN counter_result bigint,
    ADD COLUMN counter_replayed boolean,
    ADD CHECK ((counter_result IS NULL) = (counter_replayed IS NULL));
