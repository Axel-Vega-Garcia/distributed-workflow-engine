# Distributed Workflow Execution Engine

The goal is to build a durable workflow engine in Go, inspired by Temporal.
The central engineering question is how a workflow can keep making progress
when a worker crashes, a request times out, or a coordinator restarts.
We implement the scheduler and execution engine in Go using the standard library.

**Current milestone:** The coordinator serves a single HTTP liveness endpoint.
The workflow package runs validated workflows sequentially in memory.
Workflow execution is available through Go only.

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

## Run locally

Use Go 1.22 or newer. This milestone uses only the Go standard library.
From the repository root, run

```sh
go version
go run ./cmd/coordinator
```

In a second terminal, send a request with curl (use `curl.exe` in Windows PowerShell).

```sh
curl -i http://127.0.0.1:8080/healthz
```

Expect `200 OK` with the plain-text body `ok` followed by a newline.
The coordinator listens on the local machine only. Stop it with Ctrl+C.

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
See [measurements](docs/benchmarks.md) for test counts, coverage, and planned benchmarks.

## Roadmap

| Milestone | What to demonstrate |
| --- | --- |
| 1. Coordinator | Run locally, serve a health check, and verify the HTTP contract in CI. |
| 2a. Workflow models | Create independent workflow and task execution records from a definition. |
| 2b. Dependency graph | Validate dependencies, detect cycles, and produce a deterministic topological order. |
| 2c. In-memory scheduling | Track remaining prerequisites per run and make tasks ready as their dependencies succeed. |
| 2d. Local execution (current) | Run handlers sequentially with fail-fast errors and cooperative cancellation. |
| 3. Durability | Persist transitions in PostgreSQL and test recovery after a coordinator restart. |
| 4. Distributed workers | Define a gRPC API with Protocol Buffers. Test concurrent task claims, worker failures, retries, and duplicate completions. |
| 5. Operations | Package services with Docker, expose Prometheus metrics, and build Grafana dashboards. |
| 6. Cloud deployment | Provision AWS infrastructure with Terraform and run the services on Kubernetes. |

See [AGENTS.md](AGENTS.md) for design boundaries and testing conventions.
