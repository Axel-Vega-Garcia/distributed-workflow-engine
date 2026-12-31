-- Each submission has an immutable definition version keyed by execution ID.
CREATE TABLE workflow_definitions (
    execution_id text PRIMARY KEY,
    workflow_id text NOT NULL CHECK (workflow_id <> ''),
    name text NOT NULL
);
CREATE INDEX definitions_by_workflow ON workflow_definitions(workflow_id);

CREATE TABLE task_definitions (
    execution_id text REFERENCES workflow_definitions,
    task_id text CHECK (task_id <> ''),
    position integer NOT NULL CHECK (position >= 0),
    name text NOT NULL,
    task_type text NOT NULL,
    duration_ms integer NOT NULL CHECK (duration_ms BETWEEN 0 AND 5000),
    PRIMARY KEY (execution_id, task_id),
    UNIQUE (execution_id, position)
);

CREATE TABLE dependencies (
    execution_id text,
    task_id text,
    prerequisite text,
    position integer NOT NULL CHECK (position >= 0),
    PRIMARY KEY (execution_id, task_id, prerequisite),
    UNIQUE (execution_id, task_id, position),
    FOREIGN KEY (execution_id, task_id) REFERENCES task_definitions,
    FOREIGN KEY (execution_id, prerequisite) REFERENCES task_definitions,
    CHECK (task_id <> prerequisite)
);

CREATE TABLE executions (
    id text PRIMARY KEY REFERENCES workflow_definitions,
    distributed boolean NOT NULL,
    revision bigint NOT NULL DEFAULT 0 CHECK (revision >= 0),
    status text NOT NULL CHECK (status IN ('pending','running','failed','succeeded','canceled')),
    created_at timestamptz NOT NULL,
    started_at timestamptz,
    finished_at timestamptz,
    cancel_requested_at timestamptz,
    error_message text NOT NULL,
    CHECK ((status IN ('succeeded','failed','canceled')) = (finished_at IS NOT NULL))
);
CREATE INDEX executions_by_creation ON executions(created_at,id);

CREATE TABLE task_executions (
    execution_id text REFERENCES executions,
    task_id text,
    status text NOT NULL CHECK (status IN ('pending','ready','waiting','assigned','running','succeeded','failed','canceled','lost','skipped')),
    created_at timestamptz NOT NULL,
    ready_at timestamptz,
    started_at timestamptz,
    finished_at timestamptz,
    error_message text NOT NULL,
    PRIMARY KEY (execution_id,task_id),
    FOREIGN KEY (execution_id, task_id) REFERENCES task_definitions,
    CHECK ((status IN ('succeeded','failed','canceled','lost','skipped')) = (finished_at IS NOT NULL))
);

-- No retries in this version. A task can have at most one remote assignment.
CREATE TABLE assignments (
    id text PRIMARY KEY,
    execution_id text NOT NULL,
    task_id text NOT NULL,
    worker_id text NOT NULL,
    session_id text NOT NULL,
    assigned_at timestamptz NOT NULL,
    started_at timestamptz,
    finished_at timestamptz,
    status text NOT NULL CHECK (status IN ('assigned','running','succeeded','failed','canceled','lost','skipped')),
    error_message text NOT NULL,
    UNIQUE (execution_id,task_id),
    FOREIGN KEY (execution_id,task_id) REFERENCES task_executions
);
CREATE INDEX assignments_by_session ON assignments(session_id,assigned_at);

CREATE TABLE execution_events (
    event_id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    execution_id text NOT NULL REFERENCES executions,
    revision bigint NOT NULL,
    task_id text,
    status text NOT NULL,
    detail text NOT NULL,
    recorded_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    FOREIGN KEY (execution_id,task_id) REFERENCES task_executions
);
CREATE INDEX events_by_execution ON execution_events(execution_id,revision,event_id);
