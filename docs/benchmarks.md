# Measurements

## Milestone 2a test results

Measured on 2026-12-30 with the workflow models in the working tree based
on `257a2a3`. Go 1.27.5, Windows 10.0 build 26300, amd64, 14 logical
processors available. The suite used in-memory HTTP requests and workflow
objects, with no external services.

| Package | Top-level tests passed | Statements covered | Coverage |
| --- | ---: | ---: | ---: |
| `internal/coordinator` | 3 | 5/5 | 100.0% |
| `internal/workflow` | 2 | 4/4 | 100.0% |
| `cmd/coordinator` | 0 | 0/3 | 0.0% |
| **Total** | **5** | **9/12** | **75.0%** |

All five tests passed. The uncovered statements start the HTTP server in
`main`. Go counts executable statements, so the model field declarations
and status constants do not contribute to the coverage denominator.

To reproduce from the repository root in PowerShell, run

```powershell
$events = go test -count=1 -json '-coverprofile=coverage.out' ./... | ConvertFrom-Json
if ($LASTEXITCODE -ne 0) { throw "Test run failed" }
@($events | Where-Object { $_.Action -eq 'pass' -and $_.Test -and $_.Test -notmatch '/' }).Count
go tool cover '-func=coverage.out'
```

Count each passing top-level test once, excluding subtests and package events.
Use the combined profile for the repository total. Append a dated result
for each milestone with the revision, environment, and checks run.

## Milestone 2b tests and graph benchmarks

Measured 2026-12-30 in the working tree based on `b688373`. Go 1.27.5,
Windows build 26300, amd64, Intel Core Ultra 7 155U, 14 logical processors.
Formatting, vet, and tests passed. The uncached coverage run above counted
8 passing top-level tests (5 workflow, 3 coordinator) plus 15 passing
table-driven subtests. Statement coverage was 70/73 (95.9%) overall,
65/65 in workflow, 5/5 in the coordinator package and 0/3 in coordinator startup.

Run from the repository root in PowerShell:

```powershell
go test ./internal/workflow -run '^$' -bench '^BenchmarkGraph$' -benchmem -benchtime 1s -count 1
```

The [benchmark](../internal/workflow/graph_benchmark_test.go) generates
decimal task IDs starting at zero. Each task i after the root depends on
i − 1 in a chain or floor((i − 1) / 2) in a binary tree. Both have V − 1
edges. Generation and setup run outside the measured loops.

- Build indexes IDs, checks individual declarations and builds both adjacency lists.
- Validate measures the complete NewGraph call, including Build and the cycle check via Sort.
- Sort reruns Kahn's algorithm on a prebuilt graph, including fresh counts and output.

Each row is one serial Go benchmark with a one-second target, averaged over
its iterations. The operations overlap, so their times should not be summed.
Bytes represent cumulative allocations per operation, not peak memory.

| Shape | Tasks | Edges | Operation | ns/op | B/op | allocs/op |
| --- | ---: | ---: | --- | ---: | ---: | ---: |
| Linear | 100 | 99 | Build | 8165 | 13336 | 205 |
| Linear | 100 | 99 | Validate | 10816 | 16024 | 207 |
| Linear | 100 | 99 | Sort | 2215 | 2688 | 2 |
| Linear | 1000 | 999 | Build | 88140 | 152256 | 2007 |
| Linear | 1000 | 999 | Validate | 121391 | 176832 | 2009 |
| Linear | 1000 | 999 | Sort | 27415 | 24576 | 2 |
| Linear | 10000 | 9999 | Build | 1180104 | 1404145 | 20035 |
| Linear | 10000 | 9999 | Validate | 1455794 | 1649904 | 20037 |
| Linear | 10000 | 9999 | Sort | 340868 | 245760 | 2 |
| Branching | 100 | 99 | Build | 9726 | 14120 | 205 |
| Branching | 100 | 99 | Validate | 12757 | 16808 | 207 |
| Branching | 100 | 99 | Sort | 2211 | 2688 | 2 |
| Branching | 1000 | 999 | Build | 92425 | 160240 | 2007 |
| Branching | 1000 | 999 | Validate | 116797 | 184816 | 2009 |
| Branching | 1000 | 999 | Sort | 24367 | 24576 | 2 |
| Branching | 10000 | 9999 | Build | 1052339 | 1484128 | 20035 |
| Branching | 10000 | 9999 | Validate | 1453912 | 1729888 | 20037 |
| Branching | 10000 | 9999 | Sort | 305488 | 245760 | 2 |

## Milestones 2c and 2d — local scheduling and execution

Measured 2026-12-30 on the working tree based on `0e41d3d`. Go 1.27.5,
Windows build 26300, amd64, Intel Core Ultra 7 155U, 14 logical processors.
Formatting, vet and tests passed. The uncached coverage command above recorded
13 passing top-level tests (10 workflow, 3 coordinator) and 21 passing
subtests. Statement coverage was 154/158 (97.5%) overall, 149/150 in workflow,
5/5 in the coordinator package and 0/3 in coordinator startup.

Run the [local benchmarks](../internal/workflow/engine_benchmark_test.go)
from the repository root in PowerShell.

```powershell
go test ./internal/workflow -run '^$' -bench '^BenchmarkRun$' -benchmem -benchtime 1s -count 1
```

Each operation completes one successful workflow on a single execution
thread of control. Both cases use the same chains and binary trees as the
graph benchmarks. Input generation, handler registration and context setup
are outside the timed loops.

- Scheduler reuses a validated graph. It creates fresh run state, dispatches
  and completes each task, updates counts and records timestamps without handlers.
- Engine calls `Engine.Run` from scratch, including graph construction and
  validation, registry checks, scheduling, context checks, task definition
  copies and synchronous no-op handler calls.

Each row is one Go benchmark sample with a one-second target. Time and
allocations are averages per workflow. Tasks/s counts completed synthetic
tasks divided by measured seconds. These rates describe local overhead only.
They exclude application work, network I/O and storage.

| Shape | Tasks | Edges | Operation | ns/op | tasks/s | B/op | allocs/op |
| --- | ---: | ---: | --- | ---: | ---: | ---: | ---: |
| linear | 100 | 99 | Scheduler | 10963 | 9121956 | 16368 | 5 |
| linear | 100 | 99 | Engine | 43442 | 2301931 | 33976 | 311 |
| linear | 1000 | 999 | Scheduler | 126475 | 7906721 | 155891 | 5 |
| linear | 1000 | 999 | Engine | 550344 | 1817046 | 348709 | 3013 |
| linear | 10000 | 9999 | Scheduler | 1684618 | 5936070 | 1532145 | 5 |
| linear | 10000 | 9999 | Engine | 7494716 | 1334275 | 3342048 | 30041 |
| branching | 100 | 99 | Scheduler | 14189 | 7047558 | 16368 | 5 |
| branching | 100 | 99 | Engine | 52806 | 1893732 | 34760 | 311 |
| branching | 1000 | 999 | Scheduler | 122339 | 8174044 | 155890 | 5 |
| branching | 1000 | 999 | Engine | 565384 | 1768712 | 356691 | 3013 |
| branching | 10000 | 9999 | Scheduler | 1640112 | 6097156 | 1532144 | 5 |
| branching | 10000 | 9999 | Engine | 6414397 | 1558995 | 3422021 | 30041 |

## Milestone 2e — execution management and HTTP status

Measured 2026-12-30 in the working tree based on `7a25093`. Go 1.27.5,
Windows build 26300, amd64, Intel Core Ultra 7 155U, 14 logical processors.
Formatting, vet, tests and `go test -race -count=1 ./...` passed locally.
The uncached coverage procedure above produced the following results.

| Package | Top-level tests passed | Subtests passed | Statement coverage |
| --- | ---: | ---: | ---: |
| cmd/coordinator | 1 | 0 | 50.0% |
| internal/coordinator | 6 | 14 | 92.0% |
| internal/workflow | 12 | 21 | 92.7% |
| Total | 19 | 35 | 88.7% (299/337) |

The tests include concurrent HTTP submissions and reads, cancellation and
loopback server shutdown. Hosted CI verification is pending. The public
Actions runs API returned 404 and the GitHub CLI was unavailable.

Run the [status benchmark](../internal/coordinator/workflows_test.go) from
the repository root in PowerShell.

```powershell
go test ./internal/coordinator -run '^$' -bench '^BenchmarkExecutionStatus$' -benchmem -benchtime 1s -count 3
```

Each sample targets one second. Values below are the medians of three
samples per column. Each operation handles one serial `GET /workflows/{id}`
using the Go HTTP router, a locked execution snapshot, JSON encoding, and a
fresh `httptest.ResponseRecorder`. The request is reused. Setup creates and
completes one workflow of independent no-op tasks before timing. Network I/O,
submission, validation and execution are excluded. This measures local status
response cost, separate from the scheduler and engine measurements above.

| Tasks returned | Median ns/op | Observed ns/op range | Median B/op | Median allocs/op |
| ---: | ---: | ---: | ---: | ---: |
| 10 | 12812 | 12665–16275 | 5385 | 13 |
| 100 | 122528 | 117745–139262 | 40601 | 13 |
| 1000 | 1189008 | 1136686–1203968 | 494459 | 15 |

## Future performance and reliability measurements

Distributed throughput, application workload latency and recovery remain unmeasured.

| Metric | How to measure once the behavior exists |
| --- | --- |
| Task throughput | Unique successful task completions per second over a fixed measurement interval. Count retries separately. |
| Scheduling latency | P50 and P95 milliseconds from the instant all prerequisites are satisfied to dispatch. Use workflow submission for root tasks. |
| Parallel speedup | Divide sequential elapsed time by parallel elapsed time for the same workflow and input on one host. |
| Horizontal scaling efficiency | Measure throughput at 1, 2, 4, and 8 equally provisioned workers with a sustained backlog. For N workers, compute throughput(N) / (N × throughput(1)) as a percentage. |
| Failure recovery | Measure elapsed time from injected failure to resumed progress. Report successful recoveries within a stated deadline divided by all injections, including timeouts. |
| Workflow durability | After forced restarts, compare acknowledged workflow transitions with recovered state. Report counts lost and fraction preserved. |
| Duplicate side effects | Replay deliveries against a recorded test sink. Count logical operations producing multiple effects out of all replayed operations. Report missing effects separately. |
| CPU and memory | Sample CPU usage in cores and resident memory in MiB per process during the workload. Report averages and peaks. |

For each benchmark, record the revision, exact command, Go version, OS,
hardware and resource limits, worker configuration, and storage setup.
Specify workflow shape, task count and duration, input size, concurrency,
failure injection, warm-up, measurement interval, and repetitions. Keep
the workload fixed when comparing configurations and report variability.
