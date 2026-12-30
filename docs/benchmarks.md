# Measurements

## Verified test results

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

## Future performance and reliability measurements

No performance or reliability results are available yet. Creating pending
records alone cannot measure scheduling or execution.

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
