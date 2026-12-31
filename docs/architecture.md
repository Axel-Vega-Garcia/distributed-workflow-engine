# Execution architecture

The [system diagram](../README.md) shows the distributed PostgreSQL configuration.
Execution location and storage are independent choices. The default is one Go
process with local handlers and memory snapshots. Distributed mode replaces
the handler call with a remote dispatch. PostgreSQL adds a journal to either path.

## Ownership

| Boundary | Responsibility |
| --- | --- |
| [CLI](../cmd/dwe) and [SDK](../client) | Validate client inputs, submit once, poll and request cancellation over HTTP. |
| [HTTP routes](../internal/coordinator/http.go) | Decode bounded JSON, map errors to status codes and return snapshots. |
| [Manager](../internal/workflow/manager.go) | Own admission, execution IDs, cancellation and shutdown. |
| [Scheduler](../internal/workflow/scheduler.go) and [engine](../internal/workflow/engine.go) | Own one run's ready queue, retry timers, slot accounting and state transitions. |
| [Registry](../internal/remote/registry.go) and [worker](../internal/remote/worker.go) | Match capabilities, reserve capacity and exchange [gRPC messages](../api/worker/v1/worker.proto). |
| [PostgreSQL](../internal/postgres) | Migrate, fence updates, persist decisions and reload history. |
| [Telemetry](../internal/telemetry) | Expose process-local counters, gauges and histograms with bounded labels. |

## From definition to result

1. [Graph construction](../internal/workflow/graph.go) indexes IDs before
   resolving edges, so dependencies may appear later in the definition.
   It rejects duplicate, missing and self edges. Kahn's FIFO traversal must
   visit every node, including disconnected components. Construction costs
   O(V + E) time and space with expected constant-time map access.
2. Admission validates handler types and retry policy, copies the definition
   and creates a fresh execution ID. A full manager returns HTTP 429.
   Disconnecting the HTTP caller leaves an accepted run alive.
3. One goroutine per run owns the mutable prerequisite counts. Roots enter
   the ready queue in declaration order. Success decrements each dependent's
   count once. Zero releases a task. Concurrent completions can change the
   runtime order even though graph traversal is deterministic.
4. A bounded pool returns events to the owner. Waiting for a remote slot
   occupies a per-run slot. Backoff releases it. A single local slot without
   persistence or retries runs inline. The manager lock protects admission
   and membership. A separate run lock protects transitions and snapshot
   copies. Neither handler calls nor waits for worker results hold that lock.
5. Failure without a permitted retry stops dispatch, skips queued work and
   cancels siblings. The owner drains in-flight results before publishing
   the final workflow status. A list copies summaries independently, so it
   is not a point-in-time transaction across runs.

## Remote attempts and shutdown

A worker opens a bidirectional stream and advertises types and capacity.
The registry reserves a compatible slot in round-robin order under a mutex,
then drops the mutex before waiting for persistence or doing network I/O.
One stream writer serializes outbound messages in each direction. A worker
acknowledges start before handing work to its bounded handler pool.

Each attempt carries the execution, task, assignment, session and increasing
attempt number (fence). A replacement worker gets a new session even with
the same worker name. A heartbeat proves session liveness only. Individual
renewals extend claims subject to a separate task deadline. The registry
rejects stale keys, expired claims and duplicate completions. Expiry can
evict the session, making other outstanding results uncertain too.

Graceful shutdown closes admission, requests cancellation and keeps gRPC
available while the manager drains, subject to a five-second deadline.
A worker can send Started just before receiving Cancel. The owner must
still acknowledge that progress. The dispatch callback waits for the
owner's decision, even when the task context is canceled. A separate
owner-exit channel releases pending callbacks if a storage error prevents
further processing. The registry rechecks cancellation before sending a
reserved assignment. Unconfirmed cancellation can still evict a worker.

## Durability and restart

The [migrations](../internal/postgres/migrations) store per-run definitions,
ordered tasks and edges, executions, task snapshots, assignment history,
transition events and counter receipts. A schema advisory lock belongs to
one pinned PostgreSQL session. The writer serializes decisions on that
connection. Use a direct connection and a stable schema.

| Decision | What becomes durable together |
| --- | --- |
| Admission | Definition, graph, execution, initial tasks and history before HTTP 202. |
| Claim | Local running state before handler entry, or remote assignment and lease before sending. |
| Progress | Started state or lease renewal against the current attempt. |
| Completion | Attempt and logical outcome, newly ready tasks, retry time or terminal workflow state, and events. |
| Cancellation | Request before signaling handlers. Outstanding outcomes commit as they drain. |

Admission checks the final response of one atomic insert batch. For updates
the [store](../internal/postgres/store.go) checks revision, prior state,
identity, affected rows and applicable database-clock lease guards before
COMMIT. On rejection it drains and rolls back the batch. The journal keeps
a private committed snapshot. Metrics observe committed transitions and
separate attempts from logical tasks. Storage failure halts dispatch and
requires restart. An interrupted commit can leave the client uncertain.

[Restore](../internal/workflow/storage.go) checks unfinished execution modes
before changing any claim. It reconstructs readiness from committed successes,
resumes unassigned work and honors persisted retry times. An orphaned
assignment may have run even without a start acknowledgment. By default
that uncertainty fails the run. Explicitly enabled replacements must have
attempts remaining and wait for backoff and the previous lease deadline.
Cancellation suppresses replacement. See [policy fields](runbook.md#attempts-leases-and-retries).

The serialized writer simplifies ownership but limits write throughput.
History loads in full, and the journal scans task snapshots on transitions.
There is no automatic coordinator failover.

## Why effects can repeat

A worker can commit an external change and crash before reporting success.
The coordinator sees the same missing result as a crash before the change.
Opting into uncertain retries gives at-least-once behavior within a finite
attempt budget. A fence protects engine state but cannot undo an external
write. A run can exhaust its attempts without succeeding.

The [counter operation](../internal/postgres/counter.go) demonstrates one
solution. Its stable versioned key identifies the execution and logical task.
After durable start, the transaction rechecks ownership, lease, cancellation
and parameters, then commits the increment, receipt and attempt result
together. Authorized replay returns the original value. Completion is a
separate decision, so a canceled run may contain a committed increment.
Retain receipts throughout the replay window. A new submission has a new
key. Other systems need their own atomic deduplication or equivalent
coordination. See the [crash experiment](runbook.md#reproduce-the-counter-crash-in-vs-code).
