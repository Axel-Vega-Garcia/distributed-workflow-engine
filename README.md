# Distributed Workflow Execution Engine

The goal is to build a durable workflow engine in Go, inspired by Temporal.
The central engineering question is how a workflow can keep making progress
when a worker crashes, a request times out, or a coordinator restarts.
We implement the scheduler and execution engine in Go using the standard library.

The coordinator accepts workflows over HTTP, runs them in memory, and
exposes live status and cancellation. Up to four workflows can run at once
by default. Tasks within each workflow run sequentially.

## Windows demo

Open two PowerShell terminals in VS Code at the repository root. Use Go
1.22 or newer. In the first terminal, start the localhost-only coordinator.

```powershell
go run ./cmd/coordinator -max-workflows 4
```

In the second terminal, set up the following commands. Use a positive
workflow limit in the first terminal to change capacity.

```powershell
$base = 'http://127.0.0.1:8080'
Invoke-RestMethod "$base/healthz"

function Submit-DemoWorkflow([string]$Name) {
    Invoke-RestMethod -Method Post -Uri "$base/workflows" -ContentType 'application/json' -InFile ".\examples\$Name.json"
}

$run = Submit-DemoWorkflow linear
$url = "$base/workflows/$($run.id)"
do {
    $state = Invoke-RestMethod $url
    $state.tasks | Format-Table task_id, status, error_message
    if ($state.status -eq 'running') { Start-Sleep -Milliseconds 500 }
} while ($state.status -eq 'running')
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

The [manager](internal/workflow/manager.go) owns a context and goroutine per
accepted run. Disconnecting the submitting client does not cancel execution.
A read/write mutex protects admission, state transitions and snapshots.
Handlers run outside the lock. Cancellation keeps a slot occupied until
the handler returns. Completed records stay in memory until exit, so history
can grow without bound. Keep this unauthenticated demo on localhost.

## Local execution

Register handlers by task type in a [workflow.Engine](internal/workflow/engine.go)
and call `engine.Run(ctx, executionID, def)`. Each handler takes a context
and a task definition and returns an error or nil. Keep the registry and
definition unchanged during the call. An empty execution ID, invalid graph,
or missing handler returns an error before any run or handler starts.

Each run gets a [scheduler](internal/workflow/scheduler.go) with its own FIFO
queue and prerequisite counts. Roots start ready. Each success decrements
only direct dependents' counts. Reaching zero queues a task once, with ties
resolved in declaration order. The scheduler takes O(V + E) expected time
and O(V) additional space. The graph holds no execution state.

- Tasks progress from pending to ready to running to succeeded. The workflow
  moves from pending to running and succeeds after every task succeeds.
- The first handler error fails that task and the workflow. The caller gets
  the execution record and a wrapped error. No further handlers start.
- Cancellation is cooperative. The engine checks the context before dispatch
  and after each handler returns. Cancellation observed then takes precedence
  over the handler result and marks the run and any active task canceled.
  Handlers must observe the context to stop early.
- On either stop, completed tasks retain their status. All unstarted tasks
  become skipped with a finish time and no start time. No retries or rollback
  occur. Results are in definition order.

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
```

An empty formatting report means the code is formatted. Run `gofmt -w` on
any listed files. [GitHub Actions](.github/workflows/ci.yml) runs the same
checks on pushes and pull requests.
Also run `go test -race ./...` locally with a supported toolchain.
See [measurements](docs/benchmarks.md) for test counts, coverage, and benchmarks.

## Roadmap

| Milestone | What to demonstrate |
| --- | --- |
| 1. Coordinator | Run locally, serve a health check, and verify the HTTP contract in CI. |
| 2a. Workflow models | Create independent workflow and task execution records from a definition. |
| 2b. Dependency graph | Validate dependencies, detect cycles, and produce a deterministic topological order. |
| 2c. In-memory scheduling | Track remaining prerequisites per run and make tasks ready as their dependencies succeed. |
| 2d. Local execution | Run handlers sequentially with fail-fast errors and cooperative cancellation. |
| 2e. Execution management (current) | Submit, inspect, and cancel concurrent workflows through a local HTTP API. |
| 3. Durability | Persist transitions in PostgreSQL and test recovery after a coordinator restart. |
| 4. Distributed workers | Define a gRPC API with Protocol Buffers. Test concurrent task claims, worker failures, retries, and duplicate completions. |
| 5. Operations | Package services with Docker, expose Prometheus metrics, and build Grafana dashboards. |
| 6. Cloud deployment | Provision AWS infrastructure with Terraform and run the services on Kubernetes. |

See [AGENTS.md](AGENTS.md) for design boundaries and testing conventions.
