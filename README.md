# Distributed Workflow Execution Engine

The goal is to build a durable workflow engine in Go, inspired by Temporal.
The central engineering question is how a workflow can keep making progress
when a worker crashes, a request times out, or a coordinator restarts.
We will implement the scheduler and execution engine ourselves.

**Current milestone:** The coordinator serves a single HTTP liveness endpoint.
The [workflow package](internal/workflow/workflow.go) can create independent
pending executions from a reusable definition. Scheduling, running tasks,
and persistence are still planned.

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
| 2a. Workflow models (current) | Create independent workflow and task execution records from a definition. |
| 2b. In-memory execution | Validate dependencies, then build a scheduler and executor that run a small workflow in dependency order. |
| 3. Durability | Persist transitions in PostgreSQL and test recovery after a coordinator restart. |
| 4. Distributed workers | Define a gRPC API with Protocol Buffers. Test concurrent task claims, worker failures, retries, and duplicate completions. |
| 5. Operations | Package services with Docker, expose Prometheus metrics, and build Grafana dashboards. |
| 6. Cloud deployment | Provision AWS infrastructure with Terraform and run the services on Kubernetes. |

See [AGENTS.md](AGENTS.md) for design boundaries and testing conventions.
