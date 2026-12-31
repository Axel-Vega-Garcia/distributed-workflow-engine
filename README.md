# Distributed Workflow Execution Engine

A Go coordinator runs workflows across independent workers. Submit a JSON
dependency graph, inspect each task and attempt, and recover eligible work
after a process crash. The scheduler and execution engine are implemented
in this repository. The built-in handlers simulate work and demonstrate a
transactional counter.

```mermaid
flowchart LR
    CLI[dwe CLI] --> SDK[Go SDK]
    SDK -->|HTTP| C[Coordinator and DAG scheduler]
    C <-->|gRPC streams| W[Worker processes]
    C -->|Transactions| DB[(PostgreSQL)]
    P[Prometheus] -->|Scrape| C
    P -->|Scrape| W
    G[Grafana] -->|Query| P
```

* **Scheduling** validates the graph in O(V + E) time. One owner per run
  releases dependencies on success and limits the number of in-flight tasks.
* **Distributed execution** reserves compatible worker slots. Sessions,
  renewable assignment leases and attempt numbers fence stale results.
* **Durability** commits admission before HTTP acknowledgment and assignments
  before dispatch. Restart preserves successes. Retrying uncertain work
  requires explicit opt-in because an external effect may already have occurred.

[Architecture](docs/architecture.md) · [Operations and API](docs/runbook.md) · [Measurements](docs/benchmarks.md) · [MIT license](LICENSE)

## Quickstart

Use Go 1.24+, Docker with Compose v2 and Linux containers, and PowerShell.
From the repository root, choose two different URL-safe passwords. Save the
database password for subsequent starts with the same volume. Keep ports
8080, 55432, 9091 and 3000 free.

```powershell
$env:DWE_DB_PASSWORD = [Net.NetworkCredential]::new('', (Read-Host 'Database password' -AsSecureString)).Password
$env:DWE_GRAFANA_PASSWORD = [Net.NetworkCredential]::new('', (Read-Host 'Grafana password' -AsSecureString)).Password
$env:DWE_HTTP_PORT = '8080'
$env:DWE_DB_PORT = '55432'
function Invoke-WorkflowStack { docker compose -p dwe-local -f compose.yaml -f compose.monitoring.yaml @args }
Invoke-WorkflowStack up -d --build --wait
go build -o ./dwe.exe ./cmd/dwe
./dwe.exe health
./dwe.exe ready
./dwe.exe workers
$id = ./dwe.exe submit examples/branching.json
./dwe.exe get $id
./dwe.exe wait $id
```

The stack starts PostgreSQL, one coordinator, two workers, Prometheus and
Grafana. If registration is still in progress, repeat `workers`. The
[branching example](examples/branching.json) runs the two branches
independently and starts the merge after both succeed.

```json
{
  "id": "branching",
  "tasks": [
    {"id": "start", "type": "noop"},
    {"id": "left", "type": "noop", "depends_on": ["start"]},
    {"id": "right", "type": "noop", "depends_on": ["start"]},
    {"id": "merge", "type": "noop", "depends_on": ["left", "right"]}
  ]
}
```

Open [Grafana](http://127.0.0.1:3000/d/dwe-overview) as `admin` with the
Grafana password. Check [Prometheus targets](http://127.0.0.1:9091/targets)
after two scrapes. To see recovery, set `$base = 'http://127.0.0.1:8080'`
and follow [the worker kill demo](docs/runbook.md#scale-and-observe-recovery)
in the same shell. Look for attempts **1, 2, 1** and a recovered workflow.

### CLI

```powershell
./dwe.exe help
./dwe.exe list
$id = ./dwe.exe submit examples/cancellation.json
./dwe.exe -json get $id
./dwe.exe cancel $id
./dwe.exe -url http://127.0.0.1:8080 -timeout 5s -poll 250ms -wait-timeout 1m wait $id
```

Place flags before the command. Ctrl+C stops polling without canceling
the workflow. Exit codes are 0 for success, 1 for request or output errors,
2 for usage or input errors, 3 for a failed or canceled run observed by
`wait`, and 130 for interruption. If submission times out, check `list`
before resubmitting.

### Go SDK

Run `go run ./examples/sdk` against the stack. The [complete example](examples/sdk/main.go)
uses `github.com/Axel-Vega-Garcia/distributed-workflow-engine/client`.
The following snippet uses the caller’s context in a function returning an error.

```go
c, err := client.New("http://127.0.0.1:8080", 5*time.Second)
if err != nil { return err }
ctx, cancel := context.WithTimeout(ctx, time.Minute)
defer cancel()
id, err := c.Submit(ctx, client.Definition{
    ID: "hello", Tasks: []client.TaskDefinition{{ID: "first", Type: "noop"}},
})
if err != nil { return err }
run, err := c.Wait(ctx, id, 500*time.Millisecond)
if err != nil { return err }
if run.Status != client.Succeeded { return fmt.Errorf("run %s ended %s", id, run.Status) }
return nil
```

`Wait` returns terminal failures and cancellations as snapshots. Inspect
HTTP errors with `errors.As` and `*client.APIError`. The SDK also exposes
`Health`, `Ready`, `List`, `Get`, `Cancel` and `Workers`. It never replays
submissions automatically.

Stop the stack with `Invoke-WorkflowStack down`. This retains PostgreSQL data.

## Selected measurements

These local experiments used one Windows laptop with Docker Desktop and
PostgreSQL 17. The workloads and timing boundaries differ across rows.

| Experiment | Observed result |
| --- | --- |
| [Durable local execution](docs/benchmarks.md#milestone-7--durable-workflow-performance), 8 independent no-ops, one worker, median of five samples | 128.1 → 214.8 tasks/s after batching and journal changes (+67.7%) |
| [Single-node kind](docs/benchmarks.md#milestone-8--single-node-kubernetes), 32 independent 250 ms waits, two slots per pod, median of three runs | 7.688 → 49.301 tasks/s from 1 to 8 pods (6.41×) |
| [Worker kill](docs/benchmarks.md#final-recovery-checks), native processes, 850 ms task, 600 ms lease | 20/20 eligible runs recovered, 1.655 s P95 from kill to observed workflow success |
| [Kill after counter commit](docs/benchmarks.md#final-recovery-checks), native processes, 900 ms lease | 40 attempts across 20 runs produced 20 increments and 20 receipt replays |

These samples do not establish a production SLA or multi-host scaling.

## Verification and deployment

```sh
gofmt -l .
go vet ./...
go test -count=1 ./...
go test -race -count=1 ./...
```

Race detection needs a supported platform and C compiler. For PostgreSQL
and process tests, follow [the database setup](docs/runbook.md#durable-execution-with-postgresql),
set `DWE_TEST_DATABASE_URL` to a disposable development database and
`DWE_PROCESS_TESTS=1` with 8080 and 9090 free. Otherwise those tests skip.
[CI](.github/workflows/ci.yml) runs formatting, vet and regular tests with PostgreSQL.

* [Native mode](docs/runbook.md#local-windows-demo) defaults to local handlers and memory storage.
* [Local Kubernetes](docs/runbook.md#local-kubernetes-in-vs-code) uses kind and a persistent PostgreSQL volume.
* [Terraform and EKS](infra/README.md) were validated with local mocks and manifest dry runs. AWS deployment was canceled. No cloud infrastructure was provisioned.

## Limits

Use a trusted development network. The engine API and gRPC streams lack
authentication and transport encryption. One active coordinator owns each
schema, writes serialize and restart loads the full history. Workers must
cooperate with cancellation. Only the PostgreSQL counter has transactional
duplicate suppression. Other side effects require their own idempotency.
