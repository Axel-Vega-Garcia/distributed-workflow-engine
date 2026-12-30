# Distributed Workflow Execution Engine

## Goals

Build a durable distributed workflow execution engine in Go as a portfolio project.
Make each design decision explainable in a technical interview, especially
how concurrency, failures, and recovery affect correctness. Temporal is a
design reference. Implement the core scheduler and execution engine in this
repository without relying on Temporal or another workflow framework.

## Scope and planned architecture

The current milestone covers the HTTP coordinator, its tests, documentation,
and CI. The health endpoint reports that the process can respond to HTTP.

The following responsibilities describe future milestones.

- The coordinator will accept workflow submissions and expose workflow state.
- The execution engine will enforce valid state transitions. The scheduler
  will decide which tasks can run based on dependencies and prior outcomes.
- PostgreSQL will persist workflow and task state for restart recovery.
- Workers will claim tasks and report outcomes over gRPC using Protocol
  Buffers. Define retry and duplicate handling before distributing execution.
- Docker, Kubernetes, Terraform, and AWS will support deployment. Prometheus
  and Grafana will support monitoring.

## Development conventions

- Keep executable startup and configuration in `cmd/coordinator`. Keep
  implementation code in `internal` and tests alongside the code they exercise.
- Prefer the standard library and small, focused packages. Add dependencies
  and interfaces when a concrete requirement justifies them.
- Format Go code with `gofmt`. Return errors with context and handle fatal
  startup failures in `main`.
- For concurrent code, identify who owns mutable state, who stops each
  goroutine, and how cancellation reaches blocking operations.

## Verification

- Add tests for expected behavior and relevant failure cases with each change.
  Use `net/http/httptest` for HTTP routing and response contracts.
- Run `gofmt -l .` (expect no output), `go vet ./...`, and `go test ./...`
  from the repository root. Report failures and any checks that could not run.
- When concurrency is introduced, test cancellation and concurrent access,
  run `go test -race ./...` on a supported toolchain, and avoid timing
  assumptions in tests. Add restart and duplicate-delivery tests as those
  behaviors become relevant.
- Report only measured benchmark results with the command and environment.

## Incremental development

Follow the [README roadmap](README.md#roadmap). Work on one requested milestone
at a time. Describe the behavior to verify, implement the smallest working
change, run the checks, and update the README to match what works today.
Keep future components in the roadmap until their milestone is requested.
Do not commit or push without explicit user approval.
