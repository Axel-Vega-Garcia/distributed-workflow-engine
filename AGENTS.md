# Distributed Workflow Execution Engine

## Goals

Build a durable distributed workflow execution engine in Go as a portfolio project.
Make each design decision explainable in a technical interview, especially
how concurrency, failures, and recovery affect correctness. Temporal is a
design reference. Implement the core scheduler and execution engine in this
repository without relying on Temporal or another workflow framework.

## Scope and planned architecture

The coordinator exposes HTTP liveness and a local workflow API. The
`internal/workflow` manager owns admission, snapshots, and cancellation.
Different workflows may overlap. Each run has one scheduling owner and a
bounded local worker pool. Only the owner changes task state, releases
dependencies, and determines the terminal outcome. Handlers must be safe
for concurrent calls, observe cancellation and return one result per task.
Keep the one-worker path sequential. Drain in-flight work before completion.

The following responsibilities describe future milestones.

- PostgreSQL will persist workflow and task state for restart recovery.
- Distributed workers will claim tasks and report outcomes over gRPC using Protocol
  Buffers. Define retry and duplicate handling before distributing execution.
- Docker, Kubernetes, Terraform, and AWS will support deployment. Prometheus
  and Grafana will support monitoring.

## Development conventions

- Keep executable startup and configuration in `cmd/coordinator`. Keep
  implementation code in `internal` and tests alongside the code they exercise.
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
  in tests. Add restart and duplicate-delivery tests as those
  behaviors become relevant.
- Add reproducible benchmarks when performance-relevant behavior is available.
  Record actual results, workload, commands, revision, and environment in
  the same document. Never invent metrics or claim performance or reliability
  beyond the evidence.

## Incremental development

Follow the [README roadmap](README.md#roadmap) one independently testable
milestone at a time. Describe the behavior to verify, implement the smallest
working change in scope, and update the README to match what works today.
End each milestone with a concise summary of changes, verification results,
skipped or failed checks, and limitations. Leave changes uncommitted for
review. Commit or push only with explicit user approval.
