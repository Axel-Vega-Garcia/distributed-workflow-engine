// Package postgres implements the coordinator's transactional execution journal.
package postgres

import (
	"context"
	"embed"
	"errors"
	"fmt"
	"time"

	"github.com/Axel-Vega-Garcia/distributed-workflow-engine/internal/telemetry"
	"github.com/Axel-Vega-Garcia/distributed-workflow-engine/internal/workflow"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

//go:embed migrations/*.sql
var migrations embed.FS

const timeout = 3 * time.Second

// All writes use the exact session holding the advisory lock. A lost
// session cannot transparently reconnect and write under a new owner.
type Store struct {
	pool  *pgxpool.Pool
	owner *pgxpool.Conn
	gate  chan struct{}
}

func Open(url string) (*Store, error) {
	if url == "" {
		return nil, errors.New("DWE_DATABASE_URL is required")
	}
	cfg, err := pgxpool.ParseConfig(url)
	if err != nil {
		return nil, errors.New("invalid PostgreSQL configuration")
	}
	cfg.MaxConns = 2
	cfg.MinConns = 0
	cfg.ConnConfig.ConnectTimeout = timeout
	cfg.ConnConfig.RuntimeParams["statement_timeout"] = "3000"
	cfg.ConnConfig.RuntimeParams["synchronous_commit"] = "on"
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		return nil, errors.New("cannot create PostgreSQL pool")
	}
	owner, err := pool.Acquire(ctx)
	if err != nil {
		pool.Close()
		return nil, errors.New("cannot connect to PostgreSQL")
	}
	s := &Store{pool: pool, owner: owner, gate: make(chan struct{}, 1)}
	var locked bool
	if err = owner.QueryRow(ctx, "SELECT pg_try_advisory_lock(453712, hashtext(current_schema()))").Scan(&locked); err != nil || !locked {
		s.Close()
		if err != nil {
			return nil, fmt.Errorf("acquire coordinator lock: %w", err)
		}
		return nil, errors.New("another coordinator owns this database schema")
	}
	if err = s.migrate(); err != nil {
		s.Close()
		return nil, err
	}
	return s, nil
}

// Ready probes the lock-owning session. A fresh pool connection could
// succeed even after the coordinator lost exclusive ownership.
func (s *Store) Ready() bool {
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	select {
	case s.gate <- struct{}{}:
		defer func() { <-s.gate }()
	case <-ctx.Done():
		return false
	}
	return s.owner != nil && s.owner.Conn().Ping(ctx) == nil
}

func (s *Store) RegisterMetrics() {
	telemetry.GaugeFunc("postgres_pool_utilization", "Acquired connections divided by pool limit", func() float64 {
		stats := s.pool.Stat()
		return float64(stats.AcquiredConns()) / float64(stats.MaxConns())
	})
}

func (s *Store) Close() {
	s.gate <- struct{}{}
	defer func() { <-s.gate }()
	if s.owner != nil {
		s.owner.Release()
		s.owner = nil
		s.pool.Close()
	}
}

func (s *Store) write(fn func(context.Context, pgx.Tx) error) error {
	return s.withWriter(func(ctx context.Context, conn *pgx.Conn) error {
		return pgx.BeginFunc(ctx, conn, func(tx pgx.Tx) error { return fn(ctx, tx) })
	})
}

func (s *Store) withWriter(fn func(context.Context, *pgx.Conn) error) (failure error) {
	defer func() {
		if failure != nil && !errors.Is(failure, ErrStale) && !errors.Is(failure, workflow.ErrNotOwner) && !errors.Is(failure, workflow.ErrCounterConflict) {
			telemetry.Errors.Inc()
		}
	}()
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	select {
	case s.gate <- struct{}{}:
	case <-ctx.Done():
		return ctx.Err()
	}
	defer func() { <-s.gate }()
	if s.owner == nil {
		return errors.New("store closed")
	}
	defer telemetry.Timer(telemetry.Transaction)()
	return fn(ctx, s.owner.Conn())
}

func (s *Store) migrate() error {
	files, err := migrations.ReadDir("migrations")
	if err != nil {
		return err
	}
	return s.write(func(ctx context.Context, tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, "CREATE TABLE IF NOT EXISTS schema_migrations (version text PRIMARY KEY, applied_at timestamptz NOT NULL DEFAULT now())"); err != nil {
			return err
		}
		for _, file := range files {
			var done bool
			if err := tx.QueryRow(ctx, "SELECT EXISTS(SELECT FROM schema_migrations WHERE version=$1)", file.Name()).Scan(&done); err != nil {
				return err
			}
			if done {
				continue
			}
			sql, err := migrations.ReadFile("migrations/" + file.Name())
			if err != nil {
				return err
			}
			if _, err = tx.Exec(ctx, string(sql)); err != nil {
				return fmt.Errorf("migration %s: %w", file.Name(), err)
			}
			if _, err = tx.Exec(ctx, "INSERT INTO schema_migrations(version) VALUES ($1)", file.Name()); err != nil {
				return err
			}
		}
		return nil
	})
}

func stamp(t time.Time) any {
	if t.IsZero() {
		return nil
	}
	return t
}

func event(b *pgx.Batch, r workflow.Execution, task any, status, detail string) {
	b.Queue("INSERT INTO execution_events(execution_id,revision,task_id,status,detail) VALUES ($1,$2,$3,$4,$5)", r.ID, r.Revision, task, status, detail)
}

func (s *Store) Create(d workflow.Definition, r workflow.Execution, distributed bool) error {
	b := &pgx.Batch{}
	b.Queue("INSERT INTO workflow_definitions VALUES ($1,$2,$3)", r.ID, d.ID, d.Name)
	b.Queue(`INSERT INTO executions(id,distributed,status,created_at,started_at,error_message)
 VALUES ($1,$2,$3,$4,$5,$6)`, r.ID, distributed, r.Status, r.CreatedAt, stamp(r.StartedAt), r.ErrorMessage)
	event(b, r, nil, string(r.Status), "accepted")
	for i, t := range d.Tasks {
		b.Queue("INSERT INTO task_definitions VALUES ($1,$2,$3,$4,$5,$6,$7,$8)", r.ID, t.ID, i, t.Name, t.Type, int(t.DurationMS), t.Retry, t.TimeoutMS)
	}
	for i, t := range r.Tasks {
		for j, dep := range d.Tasks[i].DependsOn {
			b.Queue("INSERT INTO dependencies VALUES ($1,$2,$3,$4)", r.ID, t.TaskID, dep, j)
		}
		b.Queue("INSERT INTO task_executions VALUES ($1,$2,$3,$4,$5,$6,$7,$8)", r.ID, t.TaskID, t.Status, t.CreatedAt, stamp(t.ReadyAt), stamp(t.StartedAt), stamp(t.FinishedAt), t.ErrorMessage)
		event(b, r, t.TaskID, string(t.Status), "")
	}
	// Admission only inserts. PostgreSQL commits the implicit batch transaction
	// at Sync, and Close waits for that response, including deferred errors.
	return s.withWriter(func(ctx context.Context, conn *pgx.Conn) error {
		return conn.SendBatch(ctx, b).Close()
	})
}

var ErrStale = errors.New("stale execution revision or assignment")

// Compare-and-swap guards the entire batch. A zero-row task or assignment
// update rolls back the revision, completion, dependency releases and events.
func (s *Store) Commit(before, after workflow.Execution) error {
	if before.ID != after.ID || after.Revision != before.Revision+1 || len(before.Tasks) != len(after.Tasks) {
		return ErrStale
	}
	b := &pgx.Batch{}
	// Send BEGIN with the changes, but never queue COMMIT before checking
	// the revision, affected rows and authoritative lease response.
	b.Queue("BEGIN")
	b.Queue(`UPDATE executions SET revision=$1,status=$2,started_at=$3,finished_at=$4,
 cancel_requested_at=$5,error_message=$6 WHERE id=$7 AND revision=$8 AND status IN ('running','pending')`,
		after.Revision, after.Status, stamp(after.StartedAt), stamp(after.FinishedAt), stamp(after.CancelRequestedAt), after.ErrorMessage, after.ID, before.Revision)
	if before.CancelRequestedAt.IsZero() && !after.CancelRequestedAt.IsZero() {
		event(b, after, nil, "cancel_requested", "")
	}
	if before.Status != after.Status || before.ErrorMessage != after.ErrorMessage {
		event(b, after, nil, string(after.Status), after.ErrorMessage)
	}
	// At most one live claim is started, renewed or completed per owner event.
	// Recovery can revoke several claims without requiring an unexpired lease.
	guarded := -1
	// One live claim per decision. PostgreSQL stamps the remaining lease
	// against its own clock and returns the authoritative absolute deadline.
	leaseRow, leaseTask := -1, -1
	for i, t := range after.Tasks {
		old := before.Tasks[i]
		if old == t {
			continue
		}
		if old.TaskID != t.TaskID || t.WorkflowExecutionID != after.ID || !old.FinishedAt.IsZero() {
			return ErrStale
		}
		b.Queue(`UPDATE task_executions SET status=$1,ready_at=$2,started_at=$3,finished_at=$4,error_message=$5,
 attempt_no=$9,next_attempt_at=$10 WHERE execution_id=$6 AND task_id=$7 AND status=$8 AND attempt_no=$11`,
			t.Status, stamp(t.ReadyAt), stamp(t.StartedAt), stamp(t.FinishedAt), t.ErrorMessage, after.ID, t.TaskID, old.Status, t.Number, stamp(t.NextAttemptAt), old.Number)
		if t.Number != old.Number {
			local := old.Status == workflow.TaskReady && t.Status == workflow.TaskRunning && t.SessionID == "" && t.WorkerID == ""
			remote := old.Status == workflow.TaskWaiting && t.Status == workflow.TaskAssigned && t.SessionID != "" && t.WorkerID != "" && !t.LeaseUntil.IsZero()
			if t.Number != old.Number+1 || t.AssignmentID == "" || !(local || remote) {
				return ErrStale
			}
			var remaining any
			if remote {
				leaseRow, leaseTask = b.Len(), i
				remaining = time.Until(t.LeaseUntil).Microseconds()
			}
			b.Queue(`INSERT INTO assignments(id,execution_id,task_id,worker_id,session_id,assigned_at,status,error_message,
 attempt_no,started_at,lease_until) VALUES ($1,$2,$3,$4,$5,$6,$7,'',$8,$9,
 clock_timestamp()+$10::bigint*interval '1 microsecond') RETURNING lease_until`,
				t.AssignmentID, after.ID, t.TaskID, t.WorkerID, t.SessionID, t.AssignedAt, t.Status, t.Number, stamp(t.StartedAt), remaining)
		} else if t.AssignmentID != old.AssignmentID || t.SessionID != old.SessionID || t.WorkerID != old.WorkerID {
			return ErrStale
		} else if old.Number > 0 && (old.Status == workflow.TaskRunning || old.Status == workflow.TaskAssigned) {
			status, finish, reason := t.Status, t.FinishedAt, t.ErrorMessage
			if t.Status == workflow.TaskRetryWait {
				status, finish, reason = t.Outcome, t.EndedAt, t.Failure
			}
			// The database clock arbitrates late results, even if the owner was
			// queued behind other transactions. Revocation itself always remains legal.
			requireLive := old.SessionID != "" && status != workflow.TaskLost && status != workflow.TaskSkipped && status != workflow.TaskCanceled
			if requireLive {
				guarded = b.Len()
			}
			var remaining any
			if requireLive && old.Status == workflow.TaskRunning && status == workflow.TaskRunning && !t.LeaseUntil.Equal(old.LeaseUntil) {
				leaseRow, leaseTask = b.Len(), i
				remaining = time.Until(t.LeaseUntil).Microseconds()
			}
			b.Queue(`UPDATE assignments SET status=$1,started_at=$2,finished_at=$3,error_message=$4,
 lease_until=COALESCE(clock_timestamp()+$12::bigint*interval '1 microsecond',lease_until),retryable=$13,retry_at=$14
 WHERE id=$5 AND execution_id=$6 AND task_id=$7 AND worker_id=$8 AND session_id=$9
 AND status=$10 AND attempt_no=$11 AND (NOT $15::boolean OR lease_until>clock_timestamp())
 AND (NOT $16::boolean OR counter_result IS NOT NULL) RETURNING lease_until`,
				status, stamp(t.StartedAt), stamp(finish), reason, t.AssignmentID, after.ID, t.TaskID, t.WorkerID, t.SessionID, old.Status,
				t.Number, remaining, t.Retryable, stamp(t.NextAttemptAt), requireLive, old.IdempotencyKey != "" && status == workflow.TaskSucceeded)
		} else if t.Attempt != old.Attempt {
			return ErrStale
		}
		if t.Status != old.Status {
			event(b, after, t.TaskID, string(t.Status), t.ErrorMessage)
		}
	}
	return s.withWriter(func(ctx context.Context, conn *pgx.Conn) (err error) {
		var leaseUntil time.Time
		results := conn.SendBatch(ctx, b)
		defer func() {
			// Drain the batch before cleanup. Never reuse a failed transaction
			// or classify a failed rollback as a recoverable stale lease.
			if closeErr := results.Close(); closeErr != nil && errors.Is(err, workflow.ErrLeaseExpired) {
				err = closeErr
			}
			if conn.PgConn().TxStatus() != 'I' && !conn.IsClosed() {
				if _, rollbackErr := conn.Exec(ctx, "ROLLBACK"); rollbackErr != nil {
					conn.Close(ctx)
					err = fmt.Errorf("rollback transition: %w", rollbackErr)
				}
			}
		}()
		if _, err := results.Exec(); err != nil { // BEGIN
			return err
		}
		for index := 1; index < b.Len(); index++ {
			if index == leaseRow {
				var until time.Time
				err := results.QueryRow().Scan(&until)
				if errors.Is(err, pgx.ErrNoRows) {
					return errors.Join(ErrStale, workflow.ErrLeaseExpired)
				}
				if err != nil {
					return err
				}
				leaseUntil = until.UTC()
				continue
			}
			tag, err := results.Exec()
			if err != nil {
				return err
			}
			if tag.RowsAffected() != 1 {
				if index == guarded {
					return errors.Join(ErrStale, workflow.ErrLeaseExpired)
				}
				return ErrStale
			}
		}
		if err := results.Close(); err != nil {
			return err
		}
		tag, err := conn.Exec(ctx, "COMMIT")
		if err != nil {
			return err
		}
		if tag.String() != "COMMIT" {
			return pgx.ErrTxCommitRollback
		}
		if leaseTask >= 0 {
			after.Tasks[leaseTask].LeaseUntil = leaseUntil
		}
		return nil
	})
}
