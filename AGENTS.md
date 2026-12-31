# Distributed Workflow Execution Engine

## Goals

Build a durable distributed workflow execution engine in Go as a portfolio project.
Make each design decision explainable in a technical interview, especially
how concurrency, failures, and recovery affect correctness. Temporal is a
design reference. Implement the core scheduler and execution engine in this
repository without relying on Temporal or another workflow framework.

## Scope and planned architecture

The coordinator exposes HTTP liveness and a workflow API. The
`internal/workflow` manager owns admission, snapshots, and cancellation.
Different workflows may overlap. Each run has one scheduling owner and a
bounded local worker pool. Only the owner changes task state, releases
dependencies, and determines the terminal outcome. Handlers must be safe
for concurrent calls, observe cancellation and return one result per task.
Keep the one-worker path sequential. Drain in-flight work before completion.
Local mode is the default. Distributed mode uses the same scheduler with
the session registry in `internal/remote` and a separate `cmd/worker` process.
Keep transport messages in `api/worker/v1` and domain types in `internal/workflow`.
Regenerate both Go bindings with `scripts/generate.ps1` after contract changes.
Never reassign an uncertain task without an explicit recovery policy.
During cancellation, keep acknowledging assignment progress while draining.
Only owner exit can abandon an outstanding acknowledgment. Check recovery
mode compatibility before mutating any stored execution.

## Durable execution

Keep memory mode usable without PostgreSQL. In durable mode, use the focused
`workflow.Store` and a single advisory-lock-owning pgx writer per schema.
Add versioned SQL under `internal/postgres/migrations`. Preserve immutable
definitions, ordered edges, execution revisions, task outcomes, assignment
and session identity, cancellation requests and transition history.

Commit admission before acknowledgment, assignments before sending, and
results with newly ready tasks and terminal outcomes before publication.
Keep handlers and worker I/O outside transactions. On write failure stop
dispatch and require restart. Rebuild readiness from committed successes.
Account for serialized write latency and full history loading when evaluating changes.

Keep the admission batch atomic and wait for its final synchronization
response. For transitions, check every guard before sending COMMIT. Drain
failed batches and roll back before releasing the writer. The journal owns
its reusable rollback buffer. Never retain or publish borrowed task slices.
Compare storage changes with the [durable workload suite](docs/benchmarks.md#milestone-7--durable-workflow-performance)
using isolated schemas and unchanged durability settings.

## Attempts and automatic recovery

Keep one logical task and an immutable identity for each attempt. Increase
the per-task attempt number on every claim and use it as the fencing token.
Check the complete key, original session, live lease and revision on updates.
Worker heartbeats certify session liveness only. Renew individual active
claims separately and keep execution deadlines independent of renewals.
Use bounded timers for live claims and retry waits. Keep backoff out of slots.

Default to one attempt. Require explicit opt-in for known handler failures
and separately for uncertain outcomes. Preserve permanent failures. Commit
the old outcome and next eligible time together before a replacement. On
restart revoke orphaned claims and honor both backoff and prior lease expiry.
Only logical success releases dependents. Exhaustion and unsafe losses fail
fast. Cancellation must never cause another attempt. At-least-once execution
can repeat external effects even when stale database writes are fenced.

Follow the [PostgreSQL setup and crash demo](docs/runbook.md#durable-execution-with-postgresql).
Use isolated schemas via `DWE_TEST_DATABASE_URL` and set `DWE_PROCESS_TESTS=1`
with ports 8080 and 9090 free for the forced-restart test. Run these checks
with race detection and report skipped integrations explicitly. Keep credentials
out of source control and logs. Follow the [Windows worker recovery demo](docs/runbook.md#worker-crash-recovery-in-vs-code)
and run `go test -count=1 -v ./internal/postgres -run '^TestWorkerRecovery$'`
with both test variables set. Set `DWE_TRIALS=20` for timing runs. Report
worker detection, replacement start and completion separately.

## Logical operations and durable effects

Keep the versioned increment key stable for the execution and task across
attempts and restarts. Assignment IDs and fences identify separate attempts.
Authorize the active session, wait for durable start, and recheck ownership,
cancellation and PostgreSQL lease time in the effect transaction. Keep
duplicate detection, the counter increment and the stored result atomic.
Return the original value on authorized replay and reject conflicting parameters.
Only successful completion releases dependents. A crash or cancellation can
leave an effect committed without a successful task. Limit deduplication
claims to this operation. At-least-once handlers calling other systems need
those systems to enforce idempotency or provide equivalent coordination.

Follow the [counter crash demo](docs/runbook.md#reproduce-the-counter-crash-in-vs-code).
With the two test variables above set, run
`go test -count=1 -v -run '^TestCounterCrashRecovery$' ./internal/postgres`.
Use a test-only barrier before completion and verify PostgreSQL counter
values, receipts and assignment outcomes. Keep worker credentials separate
from database credentials. Do not add production crash switches.

## Operations

Keep native listeners on loopback and container metrics on the Compose
network. Preserve the database-only base file. Follow the [monitoring
demo](docs/runbook.md#monitoring-stack-in-vs-code) to build, scale and test the
overlay. Stop it without deleting volumes. Confirm target health, Grafana
data source connectivity and provisioned queries against a live stack.

Publish workflow transitions after commit. Separate attempts from logical
outcomes. Keep IDs in structured logs and use bounded metric labels.
Avoid credentials, payloads, per-heartbeat logging, history scans and SQL
queries during scraping. Preserve liveness independently of admission
readiness. Test metrics during concurrent collection and failure injection.
Record overhead and sampling limitations in docs/benchmarks.md.

## Local Kubernetes

Follow [the PowerShell runbook](docs/runbook.md#local-kubernetes-in-vs-code)
for image loading, Secret creation, deployment, port forwards, scaling,
workflow submission, failure injection and PVC-preserving shutdown.
Use the dedicated kind-dwe8 context and dwe namespace. Keep manifests
in k8s and reuse monitoring files through root Kustomize generators.
Keep one Recreate coordinator, session-aware worker readiness, headless
worker DNS and one persistent PostgreSQL instance. Keep liveness independent
of database readiness. Verify registrations and monitoring after replacement.
Record single-node results separately from Compose and multi-host claims.
Never delete the namespace, cluster or PVC as routine cleanup.

## AWS benchmark boundary

The [AWS configuration](infra/README.md) is validated and undeployed.
Cloud deployment was canceled. Keep local verification independent of AWS.
Do not authenticate, provision resources or publish images for local work.
Keep secrets, state, plans and artifacts outside Git. Check account and
project tags before any action and follow the scoped teardown checklist.

Keep the root local Kustomization and Compose database intact. EKS uses
the shared bases through infra/k8s, private RDS with verified TLS, a
schema-scoped login, one coordinator and two application-capable EC2 nodes.
Validate both renders and the bootstrap Job with strict server dry runs.
Use terraform fmt, init, validate and mock plan tests in infra/aws. Recheck
public prices before approval. Keep forecasts separate from billed costs.
Only claim multi-machine execution with assignment-to-instance evidence.

## Development conventions

- Keep executable startup and configuration in `cmd`, engine code in
  `internal` and the public Go SDK in `client`. Keep tests alongside the code.
  Use the SDK for all HTTP calls from `cmd/dwe`. Keep wire types aligned
  with coordinator responses and test against the real HTTP handler.
  Never replay submissions automatically. Stop polling on cancellation
  without canceling the workflow. Keep CLI JSON results separate from diagnostics.
- Prefer idiomatic Go, the standard library, and small packages. Add dependencies
  and interfaces when a concrete requirement justifies them.
- Format Go code with `gofmt`. Return errors with context and handle fatal
  startup failures in `main`.
- For concurrent code, identify who owns mutable state, who stops each
  goroutine, and how cancellation reaches blocking operations.

## Verification

- Preserve existing behavior and tests. Test meaningful new behavior and
  relevant failure cases. Use `net/http/httptest` for HTTP contracts.
- At the end of each milestone, format changed Go files and run `gofmt -l .`
  (expect no output), `go vet ./...`, and `go test ./...` from the repository
  root. Record test counts and statement coverage in
  [docs/benchmarks.md](docs/benchmarks.md).
- Test cancellation and concurrent access, run `go test -race ./...`
  on a supported toolchain, and use barriers instead of timing assumptions
  in tests. Preserve stream integration tests and verify protocol changes
  with independent localhost processes using `python scripts/distributed.py --demo`.
- Add reproducible benchmarks when performance-relevant behavior is available.
  Record actual results, workload, commands, revision, and environment in
  the same document. Never invent metrics or claim performance or reliability
  beyond the evidence.

## Incremental development

Follow the [project scope](README.md) one independently testable
milestone at a time. Describe the behavior to verify, implement the smallest
working change in scope, and update the README to match what works today.
End each milestone with a concise summary of changes, verification results,
skipped or failed checks, and limitations. Leave changes uncommitted for
review. Commit or push only with explicit user approval.
