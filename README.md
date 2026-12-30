# Distributed Workflow Execution Engine

The goal is to build a durable workflow engine in Go, inspired by Temporal.
The central engineering question is how a workflow can keep making progress
when a worker crashes, a request times out, or a coordinator restarts.
We implement the scheduler and execution engine in Go using the standard library.

The coordinator accepts workflows over HTTP, runs them in memory, and
exposes live status and cancellation. By default, four workflows can run
at once with four task workers each. Both limits are configurable.

## Windows demo

Open two PowerShell terminals in VS Code at the repository root. Use Go
1.22 or newer. In the first terminal, start the localhost-only coordinator.

```powershell
go run ./cmd/coordinator -max-workflows 4 -workers 1
```

In the second terminal, run this block. The [parallel demo](examples/parallel.json)
has one start task, four independent five-second waits, and a final merge.

```powershell
$base = 'http://127.0.0.1:8080'
Invoke-RestMethod "$base/healthz"

function Submit-DemoWorkflow([string]$Name) {
    Invoke-RestMethod -Method Post -Uri "$base/workflows" -ContentType 'application/json' -InFile ".\examples\$Name.json"
}

function Show-ParallelWorkflow {
    $run = Submit-DemoWorkflow parallel
    $url = "$base/workflows/$($run.id)"
    do {
        $state = Invoke-RestMethod $url
        $state.tasks | Format-Table task_id, status, error_message
        if ($state.status -eq 'running') { Start-Sleep -Seconds 1 }
    } while ($state.status -eq 'running')
    $elapsed = [datetimeoffset]$state.finished_at - [datetimeoffset]$state.started_at
    "Workflow $($state.status) in $($elapsed.TotalSeconds) seconds"
}
Show-ParallelWorkflow
```

After it finishes, press Ctrl+C in the first terminal. Restart with four workers.

```powershell
go run ./cmd/coordinator -max-workflows 4 -workers 4
```

In the same second terminal, repeat the demo. Compare the running task count
and server timestamps. The four waits can now overlap. The merge must wait
for all four to succeed. Restarting clears the first run's history.

```powershell
Show-ParallelWorkflow
```

Run the next block together so cancellation arrives before the work finishes.

```powershell
$run = Submit-DemoWorkflow cancellation
$url = "$base/workflows/$($run.id)"
Invoke-RestMethod -Method Post -Uri "$url/cancel"
Invoke-RestMethod $url | ConvertTo-Json -Depth 5

foreach ($name in 'branching', 'failure') {
    $run = Submit-DemoWorkflow $name
    (Invoke-RestMethod "$base/workflows/$($run.id)").tasks | Format-Table task_id, status, error_message
}
(Invoke-RestMethod "$base/workflows").executions | Format-Table id, workflow_id, status
```

Repeat the GET or list command to see terminal states. The [examples](examples)
use only `noop` (immediate success), `work` (a cancelable five-second wait)
and `fail` (intentional error). The branching example joins two successful
branches. The failure example skips the blocked task. No user code is executed.

Press Ctrl+C in the first terminal to stop. HTTP shutdown and workflow
cancellation share a five-second deadline. All history is lost on exit.

## Workflow API

| Method and path | Successful response |
| --- | --- |
| `GET /healthz` | 200 with plain text `ok` |
| `POST /workflows` | 202 with a server-generated `id` and a `Location` header |
| `GET /workflows` | 200 with an `executions` array of summaries in submission order |
| `GET /workflows/{id}` | 200 with an execution snapshot and its `tasks` |
| `POST /workflows/{id}/cancel` | 202 with the `id` once cancellation is requested. Send an empty body. |

Submit one JSON definition with an `id` and nonempty `tasks`. Each task
needs an `id` and `type`. Use `depends_on` for prerequisite IDs and optional
`name` fields for readability. The URL uses the returned execution ID.
Timestamps are RFC 3339. A zero timestamp (year 0001) indicates an event
that has not occurred. Failures include `error_message`.

Workflow errors use `{"error":"..."}`. Malformed JSON, unknown fields or
nonempty cancellation bodies return 400. Other responses include 404 for
missing executions, 405 for unsupported methods, 409 for repeated or terminal
cancellation, 413 above 1 MiB, 422 for invalid definitions or unknown task
types, 429 when all slots are occupied, and 503 during manager shutdown.
There is no waiting queue for excess submissions.

The [manager](internal/workflow/manager.go) owns a context and scheduling
goroutine per accepted run. Disconnecting the client does not cancel execution.
One lock protects admission and registry membership. Each execution has its
own lock for transitions and snapshot copies. A list contains individually
consistent summaries. Completed records remain in memory until exit, so
history can grow without bound. Keep this unauthenticated demo on localhost.

Both flags must be positive. The maximum number of simultaneous handlers is
`max-workflows × workers` (16 by default). Each pool is capped by its workflow's
task count. Dependencies may reduce actual parallelism. A run holds its
workflow slot through cancellation and worker cleanup.

## Local execution

Register handlers by task type in a [workflow.Engine](internal/workflow/engine.go)
and call `engine.RunWithWorkers(ctx, executionID, def, workers)`. The original
`engine.Run` and `workflow.NewManager` keep their sequential behavior. Use
`workflow.NewManagerWithWorkers(engine, workflowLimit, workers)` for pools.
Handlers must tolerate concurrent calls and return an error or nil. Keep the registry and
definition unchanged during the call. An empty execution ID, invalid graph,
or missing handler returns an error before any run or handler starts.

Each run gets a [scheduler](internal/workflow/scheduler.go) with its own FIFO
queue and prerequisite counts. Roots start ready. Each success decrements
only direct dependents' counts. Reaching zero queues a task once, with ties
resolved in declaration order within a release. Concurrent completion order
can vary. The scheduler takes O(V + E) expected time
and O(V) additional space. The graph holds no execution state.

One worker executes inline. Larger pools receive task indices over a bounded
channel and report outcomes on a second channel. The owner reserves a slot
until it consumes the corresponding result. Each channel can hold every
outstanding claim, so even cancellation leaves space for the final results.
The owner alone updates task states and dependency counts. Handler calls
and waits for results occur outside the execution lock. This separation
keeps dependency decisions local if dispatch later moves across a network.

### Execution and failure semantics

- Tasks move from pending to ready (`ready_at`) to running at dispatch
  (`started_at`). The owner records `finished_at` when applying the result.
  A workflow succeeds only after every task succeeds.
- The first failure the owner observes stops dispatch, preserves its task ID
  and error as the workflow cause, and cancels sibling contexts. If external
  cancellation is observed first, the final workflow status is canceled.
- Completed successes stand. A handler returning its context error or nil
  after observing cancellation is marked canceled. Other errors are recorded
  as failed on the individual task, including later failures during cleanup.
  Undispatched work and claims canceled before handler entry are skipped.
- While draining, the workflow remains running with no finish time. The
  owner collects outstanding results and joins workers before publishing
  the final status. There are no retries or rollbacks. Handlers that ignore
  cancellation can keep a run open until process exit. The coordinator
  bounds shutdown waiting to five seconds and cannot force a handler to stop.

## Dependency graph

To inspect dependencies without running handlers, call `workflow.NewGraph(def)`.
An invalid definition returns a nil graph and an error. A valid graph exposes
`Roots`, `Dependencies`, `Dependents`, and `TopologicalOrder` as task IDs.
Each query returns a copy. The two neighbor queries also report whether
the task exists. Creating pending execution records is a separate operation.

Kahn's algorithm processes a FIFO queue of tasks with no remaining prerequisites.
Roots and dependents enter the queue in declaration order when they become
eligible. If the queue drains early, a cycle blocks the remaining tasks.
Building and validating the graph takes expected O(V + E) time and O(V + E)
space for V tasks and E dependency declarations.

## How the coordinator works

- [cmd/coordinator/main.go](cmd/coordinator/main.go) sets the listen address,
  limits the time allowed to read request headers, and starts the HTTP server.
- [internal/coordinator/http.go](internal/coordinator/http.go) builds the router.
  Go's `http.ServeMux` matches the method and path, so a POST to `/healthz`
  receives `405 Method Not Allowed` and an unknown path receives `404 Not Found`.
- [internal/coordinator/http_test.go](internal/coordinator/http_test.go) sends
  requests through that router using `httptest`. This checks routing and response
  content without starting a process or reserving a port.

## Development checks

```sh
gofmt -l .
go vet ./...
go test ./...
go test -race ./...
```

An empty formatting report means the code is formatted. Run `gofmt -w` on
any listed files. [GitHub Actions](.github/workflows/ci.yml) checks formatting,
vet and regular tests. Run race detection locally with a supported toolchain.

To compare 1, 2, 4 and 8 local workers from PowerShell, run

```powershell
go test ./internal/workflow -run '^$' -bench '^BenchmarkScaling$' -benchmem -benchtime 400ms -count 3
```

See [measurements](docs/benchmarks.md) for workload definitions, results,
latency measurement limitations, and the longer CPU comparison.

## Roadmap

| Milestone | What to demonstrate |
| --- | --- |
| 1. Coordinator | Run locally, serve a health check, and verify the HTTP contract in CI. |
| 2a. Workflow models | Create independent workflow and task execution records from a definition. |
| 2b. Dependency graph | Validate dependencies, detect cycles, and produce a deterministic topological order. |
| 2c. In-memory scheduling | Track remaining prerequisites per run and make tasks ready as their dependencies succeed. |
| 2d. Local execution | Run handlers sequentially with fail-fast errors and cooperative cancellation. |
| 2e. Execution management | Submit, inspect, and cancel concurrent workflows through a local HTTP API. |
| 2f. Bounded task concurrency (current) | Dispatch independent tasks to local workers and drain outstanding work on failure. |
| 3. Durability | Persist transitions in PostgreSQL and test recovery after a coordinator restart. |
| 4. Distributed workers | Define a gRPC API with Protocol Buffers. Test concurrent task claims, worker failures, retries, and duplicate completions. |
| 5. Operations | Package services with Docker, expose Prometheus metrics, and build Grafana dashboards. |
| 6. Cloud deployment | Provision AWS infrastructure with Terraform and run the services on Kubernetes. |

See [AGENTS.md](AGENTS.md) for design boundaries and testing conventions.
