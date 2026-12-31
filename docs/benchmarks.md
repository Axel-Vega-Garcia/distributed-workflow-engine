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
loopback server shutdown. The public Actions API returned 404 during
development. The final authenticated check confirmed that
[Go CI for d0eaa93](https://github.com/Axel-Vega-Garcia/distributed-workflow-engine/actions/runs/52828021324) passed.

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

## Milestone 2f — bounded local task concurrency

Measured 2026-12-30 on the working tree based on `d0eaa93`. Go 1.27.5,
Windows build 26300, amd64, Intel Core Ultra 7 155U, 14 logical processors
and benchmark suffix `-14`. These measurements compare workers **within one
local workflow**. The earlier sequential measurements above are historical.
Use the one-worker row within each workload as the speedup baseline.

Formatting, vet, tests and the uncached race suite passed. The coverage
procedure above counted 25 passing top-level tests and 39 passing subtests.
Statement coverage was 89.6% (380/424), including 93.1% in workflow,
92.0% in internal/coordinator and 48.4% in cmd/coordinator. The repeated
race checks below also passed. These runs cover sampled interleavings.

```powershell
go test -race -count=1 ./...
go test -race -count=20 -run 'Test(Pool|ParallelHTTP|ConcurrentWorkflows|ServeDrains|ShutdownBounds|ManagerOwns)' ./...
go test ./internal/workflow -run '^$' -bench '^BenchmarkScaling$' -benchmem -benchtime 400ms -count 3
```

### Method and workloads

The [scaling benchmark](../internal/workflow/scaling_benchmark_test.go)
generates each definition once. Worker count is the only workload setting
that changes within a comparison. Each timed operation runs the full engine,
including validation, scheduling, handler instrumentation, pool creation
and cleanup where applicable, result checks and latency collection. The
one-worker path runs inline. Setup, sample buffer allocation and percentile
sorting are outside the timer. There is no HTTP, manager, persistence or
network traffic. Go calibrates iteration counts for the specified duration.

| Work | Tasks | Edges | Work per task |
| --- | ---: | ---: | --- |
| noop | 256 | 0 | Record handler entry only |
| io | 32 | 0 | Request a 3 ms sleep to simulate waiting |
| cpu | 64 | 0 | 100,000 identical xorshift iterations with a checked result |
| mixed | 38 | 64 | CPU root, four groups of four waits, one CPU join per group, four more waits per join, one final CPU join |

Task latency spans the scheduler marking the task ready to the first clock
read inside its handler. This includes queueing and handoff, excludes time
waiting for prerequisites, and differs from the API's dispatch timestamp.
Each sample pools all its task latencies and uses nearest-rank percentiles.
Tasks/s is completed tasks divided by elapsed time. Each column reports the
median of three samples except the min–max duration range. Speedup is the
one-worker median time divided by that row's median time. Efficiency is
speedup divided by worker count. Bytes are cumulative allocations per run.
Values are rounded after calculation.

| Work | Workers | ms/run | Range (ms) | Tasks/s | P50 ms | P95 ms | Speedup | Efficiency | B/run | Allocs/run |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| noop | 1 | 0.0756 | 0.0755–0.0905 | 3385423 | † | † | 1.00× | 100.0% | 93752 | 22 |
| noop | 2 | 0.2496 | 0.2391–0.2796 | 1025519 | † | 1.0007 | 0.30× | 15.1% | 94422 | 30 |
| noop | 4 | 0.2365 | 0.2020–0.2560 | 1082600 | † | 0.9994 | 0.32× | 8.0% | 94755 | 32 |
| noop | 8 | 0.2205 | 0.1985–0.2283 | 1161129 | † | 0.9955 | 0.34× | 4.3% | 95400 | 36 |
| io | 1 | 110.8379 | 109.5790–112.2337 | 288.7 | 53.5859 | 103.4018 | 1.00× | 100.0% | 12216 | 19 |
| io | 2 | 55.5319 | 54.8872–55.5510 | 576.2 | 24.8829 | 51.4701 | 2.00× | 99.8% | 13064 | 29 |
| io | 4 | 27.5572 | 27.3788–28.5218 | 1161 | 10.9499 | 24.2123 | 4.02× | 100.6% | 13576 | 33 |
| io | 8 | 13.8484 | 13.8253–14.1159 | 2311 | 3.9370 | 10.6293 | 8.00× | 100.0% | 14603 | 41 |
| cpu | 1 | 17.8071 | 16.8135–18.3740 | 3594 | 8.5228 | 18.7802 | 1.00× | 100.0% | 24504 | 20 |
| cpu | 2 | 6.8795 | 6.2916–6.9668 | 9303 | 3.0091 | 6.8240 | 2.59× | 129.4% | 25160 | 28 |
| cpu | 4 | 3.2036 | 3.0733–3.2286 | 19978 | 1.4987 | 3.0047 | 5.56× | 139.0% | 25480 | 30 |
| cpu | 8 | 2.2103 | 1.9993–2.5880 | 28956 | 1.0000 | 2.0532 | 8.06× | 100.7% | 26154 | 34 |
| mixed | 1 | 112.4522 | 111.9608–113.0197 | 337.9 | 24.7125 | 50.7268 | 1.00× | 100.0% | 17136 | 140 |
| mixed | 2 | 56.6686 | 54.5230–57.4138 | 670.6 | 10.6850 | 24.0175 | 1.98× | 99.2% | 17984 | 150 |
| mixed | 4 | 28.9178 | 28.4332–29.6560 | 1314 | 3.9099 | 10.7142 | 3.89× | 97.2% | 18510 | 154 |
| mixed | 8 | 15.0743 | 14.5867–15.4522 | 2521 | † | 4.0453 | 7.46× | 93.2% | 19532 | 162 |

† The recorded percentile was zero. The clock returned the same timestamp
at readiness and handler entry for many short intervals. These values are
below the observed timer resolution and do not establish zero latency.

### CPU sensitivity check

Some ratios exceeded 100% efficiency in the short trials. To check how
sensitive these results were to sample duration, the CPU workload was
repeated with a one-second target and its own baseline.

```powershell
go test ./internal/workflow -run '^$' -bench '^BenchmarkScaling$/^cpu$' -benchmem -benchtime 1s -count 3
```

| Work | Workers | ms/run | Range (ms) | Tasks/s | P50 ms | P95 ms | Speedup | Efficiency | B/run | Allocs/run |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| cpu | 1 | 14.8528 | 14.2316–16.1519 | 4309 | 6.9995 | 16.5134 | 1.00× | 100.0% | 24504 | 20 |
| cpu | 2 | 7.0618 | 7.0062–7.5319 | 9063 | 3.0128 | 8.1812 | 2.10× | 105.2% | 25192 | 28 |
| cpu | 4 | 3.4210 | 3.2452–3.4639 | 18708 | 1.0371 | 3.8996 | 4.34× | 108.5% | 25527 | 30 |
| cpu | 8 | 2.1275 | 2.0616–2.5908 | 30083 | 0.9986 | 2.5057 | 6.98× | 87.3% | 26220 | 34 |

The longer CPU comparison produced 6.98× at eight workers versus 8.06×
in the shorter comparison. Short runs, CPU frequency and core placement,
background load and timer granularity may all affect ratios. No affinity,
power or frequency controls were used. The results do not establish reliable
superlinear scaling.

No-op workflows slowed down at every parallel setting. Channel operations,
worker startup and synchronization add cost even with no application work.
Simulated waits overlap well. The mixed workflow also has serial joins and
less parallelism near its boundaries. These are synthetic local comparisons.
They cannot be extrapolated to distributed worker efficiency.

As a separate manual check, the compiled localhost coordinator ran
`examples/parallel.json` once per setting. One worker took 20.002 seconds
and four took 5.000 seconds by server timestamps. Polling every 250 ms
observed peaks of one and four running tasks respectively. Both runs succeeded.

## Milestone 3 — independent worker processes over gRPC

Measured 2026-12-30 in the working tree based on `8e47743`. Go 1.27.5,
Windows build 26300, amd64, Intel Core Ultra 7 155U, 14 logical processors,
Python 3.12.12. All processes ran on **one physical machine** over loopback.
The integration tests run gRPC sessions inside a test process. The following
measurements launch separate compiled coordinator and worker executables.

### Verification

Formatting, vet, `go test ./...`, module verification and binding regeneration
passed. An uncached run counted 34 passing top-level tests (2 coordinator
command, 7 coordinator API, 8 remote and 17 workflow) and 43 passing subtests.
Default package coverage was 608/944 statements (64.4%), including 183
generated statements receiving no package-local coverage. Cross-package
instrumentation counted code exercised by other packages and gave 79.9%.
The worker executable was also exercised outside coverage instrumentation.

```powershell
go test -race -count=1 ./...
go test -race -count=10 -run 'Test(DistributedShutdown|Remote|Registration|CapacityTimeout|Pool|ParallelHTTP|ConcurrentWorkflows|ServeDrains|ShutdownBounds|ManagerOwns)' ./...
go test -count=1 '-coverpkg=./...' '-coverprofile=coverage.out' ./...
go tool cover '-func=coverage.out'
```

Both race commands passed. The process demo completed the six-task fork/join
with two workers holding two assignments each. Killing one worker while four
tasks were running in a second workflow produced two lost tasks, two canceled
siblings and a skipped merge. The root remained succeeded and the run failed.

### Reproduction and timing

From repository root with ports 8080 and 9090 free, run

```powershell
python scripts/distributed.py --demo
python scripts/distributed.py --repetitions 11
```

The [harness](../scripts/distributed.py) builds the commands once, starts a
fresh coordinator per configuration, waits for registration, and warms each
workload once before eleven measured runs. One workflow is submitted at a
time with `-max-workflows 1`. All tasks are independent. The coordinator's
`-workers` bound equals the slots column. Local runs use no worker processes.
The remote scaling series holds capacity at one per process. One process
with eight slots is an additional equal-capacity comparison.

Client time is the median from just before the submission POST through
receipt and JSON decoding of the terminal GET. Each request uses a fresh
HTTP connection. The client requests a 1 ms sleep between unfinished polls.
The range shows min–max. Server time is the median difference between the
coordinator's workflow start and finish timestamps. It includes scheduling
and handler work but excludes submission validation and final polling delay.
Throughput divides task count by median client seconds. Speedup divides the
one-slot client median by the current median within each series. Efficiency
divides speedup by local slots or remote process count.

P50 and P95 use nearest ranks over pooled task timestamps from all eleven
runs. They span readiness to dispatch locally, or readiness to coordinator
receipt and processing of the worker start acknowledgment remotely. The
remote interval includes waiting for a slot and the assignment round trip.
There is no cross-process clock subtraction. A dagger marks a recorded zero
below the observed clock resolution.

#### 64 no-op tasks

| Processes × capacity | Slots | Client ms | Client range ms | Server ms | Tasks/s | P50 ms | P95 ms | Speedup | Efficiency |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| local | 1 | 16.71 | 3.45–35.81 | † | 3830.2 | † | † | 1.00× | 100.0% |
| local | 2 | 15.10 | 2.30–32.34 | † | 4238.0 | † | 0.60 | 1.11× | 55.3% |
| local | 4 | 5.53 | 2.67–42.97 | † | 11577.2 | † | † | 3.02× | 75.6% |
| local | 8 | 15.03 | 3.17–30.75 | † | 4257.5 | † | 0.53 | 1.11× | 13.9% |
| 1 × 1 | 1 | 42.41 | 26.97–107.84 | 25.60 | 1509.0 | 12.40 | 39.65 | 1.00× | 100.0% |
| 2 × 1 | 2 | 19.31 | 9.76–53.10 | 7.56 | 3313.9 | 4.33 | 16.00 | 2.20× | 109.8% |
| 4 × 1 | 4 | 12.64 | 7.26–37.42 | 4.99 | 5065.0 | 2.77 | 5.52 | 3.36× | 83.9% |
| 8 × 1 | 8 | 23.19 | 7.46–54.47 | 4.05 | 2759.4 | 2.76 | 5.84 | 1.83× | 22.9% |
| 1 × 8 | 8 | 7.39 | 6.26–24.06 | 3.23 | 8655.0 | 1.66 | 3.24 | — | — |

#### 16 simulated waits of 20 ms each

| Processes × capacity | Slots | Client ms | Client range ms | Server ms | Tasks/s | P50 ms | P95 ms | Speedup | Efficiency |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| local | 1 | 341.94 | 330.72–369.02 | 325.84 | 46.8 | 142.81 | 304.77 | 1.00× | 100.0% |
| local | 2 | 181.07 | 165.12–187.59 | 163.10 | 88.4 | 61.44 | 142.94 | 1.89× | 94.4% |
| local | 4 | 99.81 | 83.99–117.55 | 81.76 | 160.3 | 21.13 | 61.90 | 3.43× | 85.6% |
| local | 8 | 58.29 | 42.88–70.20 | 40.71 | 274.5 | † | 20.58 | 5.87× | 73.3% |
| 1 × 1 | 1 | 348.34 | 336.03–357.88 | 334.91 | 45.9 | 157.67 | 313.16 | 1.00× | 100.0% |
| 2 × 1 | 2 | 183.45 | 170.99–190.20 | 166.46 | 87.2 | 75.78 | 146.16 | 1.90× | 94.9% |
| 4 × 1 | 4 | 99.06 | 86.48–121.18 | 83.33 | 161.5 | 23.89 | 64.75 | 3.52× | 87.9% |
| 8 × 1 | 8 | 60.37 | 44.06–68.93 | 42.44 | 265.0 | 1.67 | 22.41 | 5.77× | 72.1% |
| 1 × 8 | 8 | 63.17 | 46.16–76.39 | 42.27 | 253.3 | 2.37 | 22.40 | — | — |

### Interpretation

At one slot, 64 remote no-ops added 25.70 ms to the client median compared
with local execution. This measures the combined remote path, including
serialization, scheduling, worker logging, transport and polling. It cannot
isolate wire time. For the wait workload at eight slots, the coordinator
recorded 40.71 ms locally, 42.27 ms with one eight-slot worker, and 42.44 ms
with eight single-slot workers. The median server difference between local
and eight processes was about 1.73 ms per workflow.

Short no-op runs varied substantially. Eight processes had a lower median
server duration than four but a higher median client duration. Polling,
Windows timer granularity and scheduling noise can overwhelm this difference.
Efficiency above 100% in a short trial does not establish superlinear scaling.
No hardware isolation, network delay injection or multi-host measurement
was performed. The data supports no claim about production capacity.

## Milestone 4 — PostgreSQL persistence and recovery

Measured on 2026-12-30 with the uncommitted milestone based on `5b90c4d`.
Go 1.27.5, Windows build 26300, amd64, Intel Core Ultra 7 155U, 14 logical
processors. PostgreSQL 17.12 (Debian, Docker Desktop) ran on the same host
with a named volume, loopback TCP port 55439, TLS disabled, fsync and
synchronous_commit on and 128 MB shared buffers. pgx v5.8.0 used a pool
of two with one pinned advisory-lock writer, serialized transactions and
three-second operation deadlines. No hardware isolation or network shaping.

### Verification and reproduction

Follow the [database setup](runbook.md#durable-execution-with-postgresql)
and keep ports 8080 and 9090 free. Each integration test or benchmark creates
its own schema. Without a test URL, PostgreSQL tests skip.

```powershell
$env:DWE_TEST_DATABASE_URL = $env:DWE_DATABASE_URL
$env:DWE_PROCESS_TESTS = '1'
go test -race -count=1 ./...
go test -race -count=5 -run 'Test(ConcurrentPersistence|AssignmentRollbackBlocksSend|RollbackStopsDispatch|CancellationPersistence|ReservationRequiresCommit|Pool|Remote|Shutdown|Manager)' ./internal/postgres ./internal/workflow ./internal/remote
go test -count=1 '-coverpkg=./...' '-coverprofile=coverage.out' ./...
go tool cover '-func=coverage.out'
Get-Content coverage.out | Where-Object { $_ -notmatch '/api/worker/v1/' } | Set-Content -Encoding ascii hand.out
go tool cover '-func=hand.out'
go test ./internal/postgres -run '^$' -bench '^BenchmarkPersistence$/^(0|20)ms$' -benchtime=20x -count=3
go test ./internal/postgres -run '^$' -bench '^BenchmarkPersistence$/^250ms$' -benchtime=5x -count=3
go test ./internal/postgres -run '^$' -bench '^BenchmarkRecovery$' -benchtime=1x -count=3
```

The uncached JSON test run counted 46 passing top-level tests and 47 passing
subtests. There were 37 top-level tests outside the database package and nine
PostgreSQL tests, including the compiled process demonstration. Formatting,
vet, ordinary tests, race detection and five repetitions of selected race
tests passed. Cross-package statement coverage was 80.5% overall and 85.7%
after excluding generated bindings. External binaries built by the process
test run without coverage or race instrumentation.

Forced coordinator termination after a committed success and before a second
assignment allowed the chain to finish on restart. A second kill during remote
work preserved the first success, marked the active assignment lost and
skipped the last task. Both original first-task assignments and finish times
survived. Two start events were recorded for those two initial tasks across
both workflows. These checks exercise specific failure points and do not
estimate a recovery rate or external side-effect guarantees.

### Local manager comparison

The [benchmarks](../internal/postgres/benchmark_test.go) run one workflow
at a time, eight independent tasks, two local handler slots and an admission
limit of eight. Each row reports the median of three trial statistics.
Trials used 20 workflows for no-ops and 20 ms waits, five for 250 ms waits.
Setup and Go benchmark calibration are excluded. There was no explicit warm-up.
Each trial starts with a fresh manager. The timed loop includes submission,
snapshot polling with `runtime.Gosched`, and collecting the terminal results.
Throughput counts successful tasks over that interval. Submission is mean
`Manager.Start` time. Workflow duration is mean wall time per iteration.

| Task | Storage | Submit ms | Workflow ms (range) | Tasks/s | Scheduling P50 / P95 ms | Commit P50 / P95 ms |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| No-op | Memory | 0.030 | 0.071 (0.026–0.099) | 112,660 | 0 / 0 | — |
| No-op | PostgreSQL | 13.992 | 164.56 (162.75–164.63) | 48.62 | 69.56 / 159.38 | 8.38 / 13.10 |
| 20 ms | Memory | 0.027 | 84.61 (83.35–89.84) | 94.55 | 37.72 / 65.52 | — |
| 20 ms | PostgreSQL | 22.461 | 336.77 (305.82–361.62) | 23.75 | 132.21 / 327.90 | 13.21 / 36.52 |
| 250 ms | Memory | 0 | 1,003.87 (1,002.49–1,007.60) | 7.97 | 252.85 / 753.87 | — |
| 250 ms | PostgreSQL | 18.020 | 1,320.09 (1,261.30–1,377.90) | 6.06 | 369.59 / 1,030.66 | 14.37 / 48.50 |

Percentiles use nearest rank per trial. Scheduling measures ready to local
slot claim, including time queued behind other tasks. The running-state
commit still precedes the handler. Commit timing covers the full store
transition call including batch preparation, gate wait and database I/O,
excluding admission. Each successful run uses one admission and 16 transition
transactions. Zero samples reflect timer resolution. Polling and snapshot
allocation add load, and short in-memory timings are particularly noisy.
These measurements exclude HTTP, gRPC and external worker processes.

PostgreSQL added about 164.49 ms per no-op workflow, 252.16 ms for 20 ms
waits and 316.22 ms for 250 ms waits. Longer waits reduced the relative
cost of persistence. The journal compares and copies task state on every
transition, which adds linear work in the task count per transition.

### Recovery

Each trial seeded 20 completed and four pending workflows, eight no-ops
each (192 tasks). Opening the store, acquiring ownership, checking migrations,
loading history, reconciling pending tasks and launching resumed runs took
130.49, 254.16 and 122.87 ms, a **130.49 ms median**. Seeding, database
startup, executable launch, listener readiness and waiting for resumed tasks
to finish are outside the timer. All four resumed runs were checked after
each trial. This measures manager initialization with a warm database.

## Task recovery, leases and fencing

Working tree based on `4fa9d82`, 2026-12-30. Same Windows host, Go 1.27.5,
14 logical processors, pgx configuration and PostgreSQL 17.12 Docker volume
as Milestone 4. The coordinator, database and workers shared one machine.

### Verification

An uncached JSON run with the PostgreSQL and process tests enabled counted
61 passing top-level tests (16 in the PostgreSQL package) and 55 passing
subtests. Using the Milestone 4 cross-package coverage commands gave 81.1%
overall and 86.0% excluding generated bindings. Child binaries run without
instrumentation. Formatting, vet, ordinary and race tests passed. The
expired-completion rollback test also passed three race-enabled repetitions.
Running the pinned generator twice produced identical binding hashes.

```powershell
$env:DWE_TEST_DATABASE_URL = $env:DWE_DATABASE_URL
$env:DWE_PROCESS_TESTS = '1'
go test -race -count=1 ./...
go test -race -count=5 -run 'Test(Lease|ExpiredLease|Retry|Backoff|Remote|Heartbeat|ConcurrentPersistence|AssignmentRollback|Pool|Registration)' ./internal/postgres ./internal/workflow ./internal/remote
go test -race -count=3 -run '^TestExpiredSuccessCannotReleaseChild$' ./internal/postgres
go test -count=1 '-coverpkg=./...' '-coverprofile=coverage.out' ./...
go tool cover '-func=coverage.out'
Get-Content coverage.out | Where-Object { $_ -notmatch '/api/worker/v1/' } | Set-Content -Encoding ascii hand.out
go tool cover '-func=hand.out'
```

### Controlled worker termination

Follow the [VS Code demo](runbook.md#worker-crash-recovery-in-vs-code).
Leave the coordinator ports free. The process harness creates a fresh schema
and runs a compiled coordinator with the default four slots per workflow,
one single-slot worker for no-ops and failures and two single-slot workers
for waits. The heartbeat interval was 100 ms, health timeout 1 s, lease
600 ms, per-claim renewal interval 200 ms and worker wait limit 30 s.

```powershell
$env:DWE_TEST_DATABASE_URL = $env:DWE_DATABASE_URL
$env:DWE_PROCESS_TESTS = '1'
$env:DWE_TRIALS = '20'
go test -count=1 -v -run '^TestWorkerRecovery$' ./internal/postgres
Remove-Item Env:DWE_TRIALS
```

Each trial submitted a three-task chain, a no-op, an 850 ms wait and a
dependent no-op. After observing the middle task running, the harness killed
its worker. The task allowed two attempts with uncertain replay enabled,
50 ms initial delay and no jitter. The prior lease deadline bounded the
earliest replacement. A new process restored worker capacity after each trial.

All times below start immediately before the kill request. The test polls
HTTP snapshots with a 1 ms pause between unsuccessful reads. These are
observed upper bounds including OS termination, polling and response delays.
Percentiles use nearest rank. Each series had 20 trials. The second series
added a separate observation for task completion before the final dependent.

| Observation | First P50 / P95 ms | Second P50 / P95 ms |
| --- | ---: | ---: |
| Dead session absent from worker list | 11.65 / 17.36 | 8.54 / 17.54 |
| Replacement reported running | 679.08 / 775.36 | 656.72 / 708.71 |
| Replacement task durably succeeded | Unmeasured | 1,522.29 / 1,709.29 |
| Entire workflow succeeded | 1,592.47 / 1,743.99 | 1,556.56 / 1,897.88 |

Each series recovered **20/20 eligible workflows (100% observed)** with
20 replacement attempts. Each preserved the original prefix assignment
and finish time, used the other worker, renewed the new lease and released
the child after success. Each rejected 20/20 deliberately replayed old
database completions using stale revisions after the runs finished. Those
injections were synthetic. They do not count spontaneous network duplicates.
Each run also verified a three-attempt failure, an unsafe one-attempt loss
and a coordinator crash with a live lease, outside the timed sample.

Process termination normally closes the stream promptly. This experiment
does not measure a silent network partition. Open-stream heartbeat expiry,
stale fences and missed task renewals are separate automated checks. These
samples do not establish a production recovery rate or unique external effects.

### Overhead and comparison

```powershell
go test ./internal/remote -run '^$' -bench '^BenchmarkHeartbeat$' -benchmem -benchtime=300ms -count=3
go test ./internal/postgres -run '^$' -bench '^BenchmarkRenewal$' -benchtime=50x -count=3
go test ./internal/postgres -run '^$' -bench '^BenchmarkPersistence$/^(0|20)ms$' -benchtime=20x -count=3
```

Registry processing of an already decoded heartbeat took 81.29–97.85 ns/op
(median 90.41 ns, zero allocations) in a repeat run while verification was
active. Earlier samples were as low as 26.27 ns. This excludes stream I/O and
serialization. Updating a single live lease with an execution revision check
and a synchronous PostgreSQL transaction took 3.89–7.97 ms/op (median
6.37 ms, three trials of 50 renewals). This excludes worker communication.

The previous local benchmark uses eight independent tasks, two slots and
no retries. Median trial means from three trials of 20 workflows follow.

| Workload | Milestone 4 ms | With attempts ms (range) | Tasks/s |
| --- | ---: | ---: | ---: |
| Memory no-op | 0.071 | 0.083 (0.063–0.095) | 96,085 |
| PostgreSQL no-op | 164.56 | 140.20 (98.74–141.85) | 57.06 |
| Memory 20 ms | 84.61 | 84.41 (83.82–93.56) | 94.78 |
| PostgreSQL 20 ms | 336.77 | 255.63 (244.59–268.85) | 31.29 |

The memory no-op median rose about 12 microseconds. Its ranges overlap.
The durable medians fell in these samples, with substantial variation in
database timing. Separate runs on a shared laptop cannot isolate the cost
of the schema change or establish a speedup.

## Milestone 5b — transactional counter recovery

Measured 2026-12-31 on the working tree based on `7d8116f`. Go 1.27.5,
Windows amd64, Intel Core Ultra 7 155U, 14 logical processors, Docker
PostgreSQL 17.12 on loopback with fsync and synchronous commit enabled.
The tests use fresh schemas, the existing two-connection pool and one
advisory-lock-owning writer. The processes shared one laptop.

### Crash after commit

Follow the [PowerShell setup](runbook.md#reproduce-the-counter-crash-in-vs-code)
and leave 8080 and 9090 free. With PostgreSQL running, use

```powershell
$env:DWE_TEST_DATABASE_URL = $env:DWE_DATABASE_URL
$env:DWE_PROCESS_TESTS = '1'
$env:DWE_TRIALS = '20'
go test -count=1 -v -run '^TestCounterCrashRecovery$' ./internal/postgres
Remove-Item Env:DWE_TRIALS
go test ./internal/postgres -run '^$' -bench '^BenchmarkCounter$' -benchtime=30x -benchmem -count=3
```

The [process experiment](../internal/postgres/effect_process_test.go) submits
one workflow at a time, each with a single increment of the same `orders`
counter. Each execution gets a distinct key. The first process runs the
worker loop in a test binary with a unary RPC interceptor. It pauses after
receiving the committed result and before returning it to the task handler.
The test checks PostgreSQL while the first attempt is running, starts a
replacement worker binary, kills the paused process and waits for success.
It checks the durable counter, receipt count, original and replacement
assignment outcomes, key continuity, saved result and replay flag. It then
injects a late RPC using the original key and fence and rechecks the count.

Each worker had one slot. Heartbeats were 100 ms apart, the worker timeout
was 600 ms, lease duration 900 ms and renewal interval 300 ms. The policy
allowed two attempts, 50 ms initial delay and no jitter, with uncertain
replay enabled. The prior lease deadline can dominate replacement delay.

| Completed series | Observed |
| --- | ---: |
| Worker kills after the effect committed | 20 |
| Recovered workflows | 20/20 (100% observed) |
| Attempts | 40 |
| Counter value and unique receipts | 20 each |
| Replacement calls that replayed a receipt | 20 |
| Additional increments on replay | 0 |
| Injected stale RPCs rejected | 20/20 |

| Observed interval | Samples | P50 ms | P95 ms |
| --- | ---: | ---: | ---: |
| Kill request to worker absent from registry | 20 | 4.77 | 10.14 |
| Kill request to successful workflow snapshot | 20 | 940.73 | 1,014.84 |
| Last heartbeat send to silent stream eviction | 20 | 601.33 | 603.84 |

Nearest-rank percentiles include scheduling and transport delays. The first
two intervals include process termination and HTTP polling with a 1 ms pause
between unsuccessful reads. To measure silence separately, the client sent
one heartbeat and kept its stream open without sending more. This is a
controlled missing-heartbeat case. Forced process termination normally
closes the stream promptly. The previous worker-recovery experiment used
an 850 ms wait and a shorter lease, so its recovery time is not directly
comparable to this counter workload.

Two additional controls passed outside the sample. Killing a worker before
the increment RPC left the counter unchanged until the replacement applied
the effect. Restarting the coordinator after the commit preserved the receipt
and the replacement replayed it. An earlier 20-trial run timed out waiting
for the first worker's barrier during a host interruption. Its partial data
was excluded. The table reports one complete rerun with per-trial logging.
These observations do not estimate a production recovery rate.

### Transaction cost

The benchmark pre-created 30 distinct running claims per trial. Replay trials
also pre-applied each operation. The timed loop invoked the store directly,
serially, against one counter. The transaction includes ownership checks,
row locks, receipt handling, assignment observation and commit. It excludes
workflow preparation, network RPCs to workers and verification. Median trial
means and ranges over three trials follow.

| Operation | Median ms/op | Range ms/op | Median B/op | Median allocs/op |
| --- | ---: | ---: | ---: | ---: |
| First increment and receipt | 5.809 | 5.301–6.718 | 3,030 | 72 |
| Replay original value | 3.935 | 3.503–4.592 | 2,124 | 53 |

### Verification

With the test URL and process flag set, 69 top-level tests, including 22
PostgreSQL tests, and 57 subtests passed. Cross-package statement coverage
was 77.3% overall and 83.5% excluding generated bindings. Independent child
binaries contribute no coverage to the parent profile. Formatting, vet,
the full race suite, five repetitions of targeted race tests, migration
checks and two matching protocol generations passed.

```powershell
go test -race -count=1 ./...
go test -race -count=5 -run 'Test(CounterConcurrent|CounterOwnership|CounterCancel|CounterInterrupted|CounterStart|DurableCancel|Lease|Expired|Heartbeat|RemoteRetry|RetryRollback|RollbackStops|ConcurrentPersistence)' ./internal/postgres ./internal/remote
go test -count=1 -json '-coverpkg=./...' '-coverprofile=coverage.out' ./...
go tool cover '-func=coverage.out'
Get-Content coverage.out | Where-Object { $_ -notmatch '/api/worker/v1/' } | Set-Content -Encoding ascii hand.out
go tool cover '-func=hand.out'
```

## Milestone 6 — instrumentation and local monitoring

Measured December 31, 2026 on the working tree over `397556f`. Windows
amd64, Go 1.27.5, Intel Core Ultra 7 155U, 14 logical processors available,
Docker Desktop Engine 29.10.2, Compose v5.8.1, Linux containers with
7.477 GiB available. PostgreSQL 17 used an existing local volume.

### Verification and scheduler overhead

With `DWE_TEST_DATABASE_URL` set to the isolated development database,
`DWE_PROCESS_TESTS=1` and ports 8080 and 9090 free, formatting, vet,
the full suite and race detection passed. The coverage run passed 70
top-level tests and 60 subtests with no skips, including 22 PostgreSQL
package tests and four subtests. Statement coverage was 76.5% overall
and 81.8% excluding generated worker bindings. Use the coverage profile
commands above with the same environment.

```powershell
go test ./internal/workflow -run '^$' -bench '^BenchmarkObservation$' -count=5 -benchmem -benchtime=500ms
```

Each iteration creates a scheduler for the same prevalidated graph of 64
independent no-op tasks and advances them sequentially. This isolates
scheduler metric updates with logging suppressed. It excludes HTTP,
scrapes, worker transport and persistence.

| Observation | Five runs (ns/workflow) | Median µs/workflow | B/op | Allocs/op |
| --- | --- | ---: | ---: | ---: |
| Off | 37644, 40095, 44223, 43223, 39680 | 40.095 | 28064 | 69 |
| On | 78924, 66609, 68154, 84813, 51440 | 68.154 | 29912 | 74 |

The difference in medians was 28.059 µs per workflow (about 70% on
this minimal workload), 1,848 bytes and five allocations. Real task
durations and database calls can change that fraction substantially.

### Docker and monitoring

Use the [PowerShell setup](runbook.md#monitoring-stack-in-vs-code)
including the stack function and build. The isolated run used project
`dwe-observe6`, API port 18080 and database port 55448. Both final
images ran as 65532:65532. Local Docker image sizes were 36,476,377 bytes
for the coordinator and 30,880,341 bytes for the worker.

```powershell
Invoke-WorkflowStack down
Measure-Command { Invoke-WorkflowStack up -d --wait --wait-timeout 90 }
Invoke-WorkflowStack images -q coordinator worker | Sort-Object -Unique | ForEach-Object {
    docker image inspect --format '{{.Size}} {{.Config.User}}' $_
}
(Invoke-RestMethod 'http://127.0.0.1:9091/api/v1/targets').data.activeTargets |
    Select-Object scrapeUrl,health,lastScrapeDuration
docker stats --no-stream --format '{{.Name}} {{.CPUPerc}} {{.MemUsage}}'
Invoke-RestMethod -Method Post -Uri "$base/workflows" -ContentType application/json -InFile examples/parallel.json
Start-Sleep -Milliseconds 900
docker stats --no-stream --format '{{.Name}} {{.CPUPerc}} {{.MemUsage}}'
```

One warm start took 8.814 s to satisfy Compose startup and health
conditions, excluding builds and time to first successful scrapes.
With five-second scrapes, the last observed durations were 10.402 ms
for the coordinator and 2.297 and 3.162 ms for the two workers.
Grafana's `/api/datasources/uid/dwe/health` succeeded. Its
`/api/dashboards/uid/dwe-overview` returned 14 panels. All 36 expressions
executed successfully through Prometheus `/api/v1/query`. This checks
provisioning and query validity without checking browser rendering.

| Service | Idle CPU % | Idle MiB | Active CPU % | Active MiB |
| --- | ---: | ---: | ---: | ---: |
| Coordinator | 3.37 | 6.895 | 4.25 | 8.52 |
| Worker 1 | 0.06 | 3.789 | 0.26 | 5.027 |
| Worker 2 | 0.07 | 5.172 | 0.53 | 6.461 |
| PostgreSQL | 4.61 | 25.77 | 0.34 | 27.03 |
| Prometheus | 0.00 | 21.63 | 1.71 | 22.83 |
| Grafana | 0.27 | 100.5 | 0.87 | 99.22 |

These are single Docker samples after query checks and during one
six-task successful run with four concurrent five-second waits. Startup
and background activity can dominate individual samples.

### Failure observations

Following the [worker kill demo](runbook.md#scale-and-observe-recovery)
with two workers, the surviving worker completed the workflow. Attempt
counts were 1/2/1 with the original prepare assignment preserved.
Successful logical tasks rose from 6 to 9, lease renewals from 19 to 24
and free slots fell from 4 to 2. Disconnects, retries, recovered tasks
and recovered workflows each rose from zero to one.

For the [counter crash test](runbook.md#reproduce-the-counter-crash-in-vs-code),
the monitoring run temporarily published coordinator gRPC on loopback
port 9090 and stopped the Compose workers. The test worker paused with
`DWE_EFFECT_PHASE=after` after committing the increment. After killing it,
starting three Compose workers completed the workflow. Both attempts
returned 1, only the second was a replay and the orders counter was 1.
`dwe_duplicates_suppressed_total` increased from zero to one. Prometheus
reported four healthy application targets and six free slots. All seven
containers exited with code zero on stop. The database volume was retained.
These individual injections exercise the supported counter operation
and retry policy. They cannot establish a general recovery rate.

## Milestone 7 — durable workflow performance

December 31, 2026. Baseline `35c78940bf7eb98857ce2aeea81a2fac6a6248f4`
plus the new test-only [benchmark](../internal/postgres/durable_benchmark_test.go)
versus the uncommitted storage changes over that revision. Same Windows
amd64 laptop, Intel Core Ultra 7 155U, 14 logical processors available,
Go 1.27.5, pgx 5.8.0 and Docker Desktop as Milestone 6. PostgreSQL 17.12
on loopback TCP 55439, TLS off, named volume, 128 MB shared buffers,
fsync and synchronous_commit on. Two pool connections, one pinned writer,
three-second operation timeout. Each test owns a fresh random schema.
No global statistics resets, network shaping or host isolation.

### Evidence and design

In a separate four-workflow baseline profile, the process sampled 470 ms
of CPU over 5.56 s. The writer gate accumulated 15.27 goroutine-seconds
of blocking. Idle handler goroutines waiting for jobs accumulated 81.15 s.
These waits overlap. The heap allocation profile attributed 10.56 of
25.8 MiB (41%) to task snapshot cloning. Profiles include setup and warmup.
The warmed pgx trace showed three server synchronization responses per
write decision (BEGIN, statement batch, COMMIT). More local handlers
cannot overlap those waits on the advisory-lock session.

* Admission now sends the inserts as one implicitly atomic pgx batch and
  checks the final response. Transitions send BEGIN in the update batch
  and still require a separate successful COMMIT after all row counts,
  revision, identity, lease and effect guards pass. A rejected batch is
  drained and rolled back before releasing the writer. Failed rollback
  closes the connection. Database-stamped lease values publish after commit.
* The per-run journal reuses its private task slice on successful writes.
  It still copies task values under the execution lock, keeping rollback
  state independent of mutable tasks. Terminal restart reconciliation
  preserves its pre-commit snapshot for metrics.
* No change to transaction count, isolation, ownership, locks, retry or
  effect transactions. The existing update loop already skips unchanged
  tasks. Primary and unique keys cover the execution, task and assignment
  lookups. No measured evidence justified new indexes, a second writer or
  a migration. No SQL plan or server lock-time attribution is claimed.
  Startup still loads every historical task in one statement for API
  compatibility. The journal still scans and copies O(tasks) per decision.

### Matched measurements

Local durable manager with the demo engine, default telemetry and logs,
no HTTP, remote worker, deliberate scrape load or failures. Each sample
warms one wave, traces a second wave outside the timer, then times eight
waves. In each wave the manager starts one or four runs back to back,
waits for all terminal commits and reads each final snapshot once. Five
samples per workload per version. Values below are column-wise medians
across the five samples. Arrows go from baseline to working tree.

| Workload per wave | Tasks/s | Change | Mean workflow ms | Scheduling P50 ms | Scheduling P95 ms |
| --- | ---: | ---: | ---: | ---: | ---: |
| 8 independent no-ops, 1 worker | 128.1 → 214.8 | +67.7% (1.68×) | 62.36 → 37.23 | 28.17 → 17.71 | 58.74 → 32.86 |
| 16 independent 20 ms waits, 4 workers | 77.83 → 120.5 | +54.8% (1.55×) | 205.5 → 132.8 | 74.19 → 48.97 | 175.44 → 105.99 |
| 1 root, 30 branches, 1 merge, 4 workers, all no-op | 167.8 → 207.5 | +23.7% (1.24×) | 190.7 → 154.2 | 76.08 → 59.73 | 161.39 → 133.27 |
| 4 runs × 16 independent no-ops, 4 workers each | 167.0 → 220.1 | +31.8% (1.32×) | 366.2 → 279.7 | 164.77 → 115.04 | 325.14 → 239.87 |

Workflow time starts just before Manager.Start and ends upon return from
the successful terminal store commit, including admission. Task throughput
uses whole-wave elapsed time. Scheduling uses nearest-rank percentiles of
ready-to-assigned timestamps across all tasks in each sample, including
queued work. This does not measure remote handler startup.

| Workload | Mean ms/transaction | Transactions/task (both) | Syncs/task | CPU % | RSS MiB | Allocated bytes/wave |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| No-op | 3.566 → 2.178 | 2.125 | 6.375 → 4.125 | 12.30 → 20.65 | 64.35 → 63.97 | 139495 → 91697 |
| Simulated I/O | 5.655 → 2.308 | 2.0625 | 6.188 → 4.062 | 11.26 → 4.52 | 66.05 → 65.06 | 378463 → 182006 |
| Fork/merge | 2.916 → 2.355 | 2.03125 | 6.094 → 4.031 | 11.28 → 16.80 | 67.39 → 66.77 | 1291837 → 507774 |
| Four runs | 2.884 → 2.187 | 2.0625 | 6.188 → 4.062 | 12.23 → 13.26 | 67.61 → 66.73 | 1493819 → 710291 |

Transaction means use deltas of the Prometheus writer duration sum and
count, including admission and synchronous commit, excluding gate wait.
Syncs count pgx ReadyForQuery responses on the warmed writer, including
admission. They measure protocol boundaries, not SQL statements or packets.
CPU is Go test process CPU time divided by elapsed time (100% per core).
RSS is its end sample. Neither includes PostgreSQL. Short runs and Windows
accounting granularity make CPU noisy. CPU utilization rose for three
workloads. Allocation volume fell 34–61% while allocation counts increased
about 1–2%. RSS changed little.

### Variability and recovery

Baseline throughput ranges in table order were 123.9–146.2, 35.78–92.34,
142.1–173.6 and 145.9–179.1 tasks/s. Working tree ranges were 195.3–219.2,
117.1–123.4, 156.8–214.2 and 217.3–223.3. The slow I/O baseline in
particular warrants caution. Three extra pairs using four waves per
sample, in AB/BA/AB order, gave median tasks/s of 167.1 → 184.9 (+10.7%),
108.1 → 117.3 (+8.5%), 169.1 → 161.2 (−4.7%) and 137.6 → 197.9 (+43.8%).
The size of the gains depends on host load and run order.

BenchmarkRecovery includes connecting, migrations, full history load
and manager restore for 20 completed and four pending eight-task runs.
Seeding and waiting for resumed completion are excluded. Five one-iteration
samples gave a median of 50.42 → 52.63 ms (+4.4%, slower). The three
additional pairs gave 53.52 → 60.82 ms.

To investigate the reversals, five more alternating pairs isolated fork/merge
at eight waves and recovery at one iteration. Fork/merge medians were
175.8 → 209.9 tasks/s (+19.4%), with ranges 167.4–178.1 and 200.2–224.2.
Recovery medians were 55.01 → 39.53 ms, with overlapping ranges
39.43–66.76 and 32.72–53.87 ms. The direction changed across samples.
There is no consistent recovery improvement or regression at this size.

### Reproduction

Use the PostgreSQL setup in the README. From the review working tree,
build the baseline in a separate directory with only the benchmark added.
Run the same commands for each version from the repository root.

```powershell
$env:DWE_TEST_DATABASE_URL = $env:DWE_DATABASE_URL
$old = Join-Path $env:TEMP ("dwe-base-" + [guid]::NewGuid())
git worktree add --detach $old 35c7894
Copy-Item internal/postgres/durable_benchmark_test.go "$old/internal/postgres/"
function Measure-DurableWorkflows {
    go test ./internal/postgres -run '^$' -bench '^BenchmarkDurable$' -benchtime=8x -count=5 -benchmem
    go test ./internal/postgres -run '^$' -bench '^BenchmarkRecovery$' -benchtime=1x -count=5
}
Push-Location $old
Measure-DurableWorkflows
go test ./internal/postgres -run '^$' -bench '^BenchmarkDurable$/^parallel' -benchtime=8x -o "$env:TEMP\dwe7.test.exe" -blockprofile "$env:TEMP\dwe7.block" -cpuprofile "$env:TEMP\dwe7.cpu" -memprofile "$env:TEMP\dwe7.mem"
foreach ($p in 'block','cpu','mem') {
    go tool pprof -top -cum "$env:TEMP\dwe7.test.exe" "$env:TEMP\dwe7.$p"
}
go test -c -o "$env:TEMP\dwe7base.test.exe" ./internal/postgres
Pop-Location
Measure-DurableWorkflows
go test -c -o "$env:TEMP\dwe7opt.test.exe" ./internal/postgres
foreach ($v in 'base','opt','opt','base','base','opt') {
    & "$env:TEMP\dwe7$v.test.exe" '-test.run=^$' '-test.bench=^BenchmarkDurable$' '-test.benchtime=4x' '-test.benchmem'
    & "$env:TEMP\dwe7$v.test.exe" '-test.run=^$' '-test.bench=^BenchmarkRecovery$' '-test.benchtime=1x'
}
foreach ($v in 'base','opt','opt','base','base','opt','opt','base','base','opt') {
    & "$env:TEMP\dwe7$v.test.exe" '-test.run=^$' '-test.bench=^BenchmarkDurable$/^fork' '-test.benchtime=8x' '-test.benchmem'
    & "$env:TEMP\dwe7$v.test.exe" '-test.run=^$' '-test.bench=^BenchmarkRecovery$' '-test.benchtime=1x'
}
```

### Regression checks

Formatting, vet, the full ordinary and race suites and five repetitions
of the targeted race checks passed. The uncached coverage run passed 72
top-level tests and 62 subtests with no skips (24 top-level and six
subtests in the PostgreSQL package). Using the Milestone 5b coverage
commands, statement coverage was 76.5% overall and 81.8% excluding
generated worker bindings. External process binaries are outside the profile.

Rebuilt both application images and ran the Milestone 6 Compose overlay
on the retained test volume. The parallel example completed six tasks
across two workers. Prometheus showed three healthy targets and six
successes. Grafana's data source check passed, and all 36 queries from
the 14 provisioned panels executed successfully. Shutdown retained the volume.

The integration suite includes deferred errors at admission and completion,
two concurrent retrying parents feeding one merge, expired lease races,
stale revisions, migration of old assignments, cancellation, failed writes,
restart and effect replay. The commit-failure tests inject constraints
that let individual statements succeed but fail at the transaction boundary.

With PostgreSQL enabled and ports 8080 and 9090 free, the compiled process
experiments below passed on the optimized build.

* Killing the worker during an 850 ms task recovered 20/20 workflows.
  P50/P95 from kill to detection was 3.86/4.63 ms, to replacement running
  611.33/615.00 ms, to task success 1467.49/1470.39 ms and to workflow
  success 1475.70/1480.24 ms. The prior success was preserved and all 20
  stale database results were rejected.
* Killing after the counter commit recovered 20/20 runs in 893.72/902.56 ms
  P50/P95. Forty attempts produced 20 increments and 20 replays. All 20
  stale RPCs were rejected. Detection took 4.05/5.86 ms. This guarantee
  applies only to the transactionally coordinated counter operation.

```powershell
$env:DWE_PROCESS_TESTS = '1'
go test -count=1 ./...
go test -race -count=1 ./...
go test -race -count=5 -run 'Test(DeferredCommitFailures|ConcurrentRetryMerge|ConcurrentPersistence|Expired|Lease|Stale|RetryRollback|DurableCancel|CancellationPersistence|CounterConcurrent|CounterCancel|RollbackStops|AssignmentRollback)' ./internal/postgres ./internal/remote
go test -race -count=5 -run 'Test(Manager|CommittedMetrics|Pool)' ./internal/workflow
$env:DWE_TRIALS = '20'
go test -count=1 -v ./internal/postgres -run '^Test(WorkerRecovery|CounterCrashRecovery)$'
Remove-Item Env:DWE_TRIALS
```

## Milestone 8 — single-node Kubernetes

December 31, 2026, working tree over `e815af9`, same Windows laptop and
Docker Desktop as Milestone 7. kind 0.30.0, Kubernetes 1.34.0, kubectl
1.36.1. One Linux node, no host isolation. PostgreSQL 17 with default
settings, synchronous writer, migrations 001–003, standard 1 GiB PVC.
Coordinator and PostgreSQL limits were 1 CPU and 256 and 512 MiB respectively.
Each worker had 500m CPU, 128 MiB and two slots. Workflow concurrency
within a run was capped at 16 tasks. Prometheus and Grafana were running.

Follow the [local runbook](runbook.md#local-kubernetes-in-vs-code),
forward the coordinator to 18080, and run
`python scripts/kube_bench.py --failures 3` on the isolated cluster.
Use no other submissions. The script also supports omitting the destructive
failure trials. The final scaling pass below used that option. Each row
is the median of three successive workflows of 32 independent 250 ms waits.
Time uses coordinator creation and finish timestamps, excluding client
and final commit response latency. Throughput divides 32 by that interval.
Scheduling uses nearest-rank ready-to-assignment percentiles per run.
Registration is one sample from invoking scale until the API reports
the requested count (50 ms polling), including scale-down for the first row.

| Workers | Registration s | Duration s | Tasks/s | Scheduling P50/P95 ms |
| ---: | ---: | ---: | ---: | ---: |
| 1 | 0.125 | 4.162 | 7.688 | 1840.53 / 3903.65 |
| 2 | 0.593 | 2.233 | 14.332 | 899.39 / 1967.27 |
| 4 | 0.563 | 1.079 | 29.651 | 314.06 / 822.47 |
| 8 | 0.656 | 0.649 | 49.301 | 60.61 / 387.30 |

All requested workers participated. The 6.41× throughput ratio applies
only to this single-node simulated I/O workload. Scaling back to two took
1.25 s. One warm apply from zero replicas to StatefulSet rollout and all
Deployments available took 22.95 s including one coordinator startup
restart. Cold deployment included an image import failure and manual
correction, so there is no clean cold timing.

Three force deletions during the five-second middle task of recovery.json
all preserved the first assignment and succeeded on another worker.
Seconds from delete command to registry removal, replacement running
and workflow success were 0.157/2.891/7.907, 0.125/2.890/7.906 and
0.109/2.953/7.953. These include kubectl and polling overhead.

Initial fault checks before adding worker reconnect used Kubernetes
container restarts. A kill immediately followed by pod deletion recorded
graceful cancellation. To isolate abrupt loss, suspend the running
coordinator container on the kind node with SIGSTOP before force deletion
during the same middle task. The replacement initially rejected concurrent
ownership, became ready after 29.02 s and completed at 35.83 s with the
original first assignment and attempts 1/2/1. Repeated replacements led to
worker backoff around 53 s. With reconnect enabled, one idle
`kubectl -n dwe rollout restart deployment/coordinator` took 6.26 s
through two registrations without worker restarts. These are different
experiments. Recreating postgres-0 retained the PV, 17 successes, one
cancellation and the counter. Liveness stayed 200 while readiness was 503.

For the counter check, scale workers to zero, forward coordinator gRPC to
9090 and use the Milestone 6 native test worker with the after-commit barrier.
After killing that process and scaling to two pods, PostgreSQL showed lost
and successful attempts with result 1, one replay and orders=1. This
injection used a native worker against the cluster. Prometheus reported
four retries, four recovered tasks and one suppression including the three
worker pod trials. Four worker targets and the coordinator were up after
scale-out. Removed targets can briefly show down after scale-in. Grafana
data source health passed and all 36 expressions from 14 panels executed.

One initial idle sample from `kubectl get --raw /api/v1/nodes/dwe8-control-plane/proxy/stats/summary`
gave CPU millicores and working-set MiB of 3.52/9.17 coordinator,
11.61/5.91 and 8.58/4.97 workers, 25.03/37.82 PostgreSQL, 1.57/19.58
Prometheus and 4.45/95.76 Grafana. These are point observations.
Final formatting, vet, full PostgreSQL/process and race checks passed.
Using the earlier cross-package coverage commands yielded 73 top-level
passes, 62 subtest passes, no skips and 76.8% coverage (82.0% excluding
generated bindings).

## Milestone 9 — AWS preparation

Working tree over `f0cc0cd`, December 31, 2026. On the same Windows
host with PostgreSQL and process tests enabled, 73 top-level tests and
62 subtests passed without skips. Statement coverage remained 76.8%
overall and 82.0% excluding generated bindings using the earlier
cross-package commands. Vet, formatting, the race suite, both image
builds, two Terraform mock-plan tests and three Python tests passed.
Both Kustomizations and the setup Job passed server dry runs on kind.
The local render was byte-identical to the previous one. The setup SQL
and three migrations ran against disposable local PostgreSQL 17.

The [AWS runbook](../infra/README.md) contains estimates and a proposed
two-instance placement check. No authenticated AWS plan, provisioned
resources, billed costs or cloud performance results were obtained.

## Milestone 10 — CLI and Go SDK

Working tree over `255b699`, December 31, 2026, Windows amd64, Go 1.27.5.
Used the local PostgreSQL test database with `DWE_TEST_DATABASE_URL` and
`DWE_PROCESS_TESTS=1`. Ran `gofmt -l .`, `go vet ./...`,
`go test -count=1 ./...`, `go test -race -count=1 ./...` and
`go test -json -count=1 -coverpkg=./... -coverprofile=coverage.out ./...`.
Count pass events with a nonempty Test field, separating subtests by
the slash in their names. Use `go tool cover -func=coverage.out` for the
total and exclude lines containing `/api/worker/v1/` for handwritten code.

Formatting, vet and the final regular and race suites passed. The
coverage run passed 80 top-level tests and 81 subtests without skips,
including 24 top-level PostgreSQL package tests. Statement coverage
was 78.3% overall and 83.1% excluding generated worker bindings.

One race-enabled run failed in the existing `TestDistributedShutdown`
with a lost assignment during cancellation. The focused command
`go test -race -count=30 -run '^TestDistributedShutdown$' ./cmd/coordinator`
passed all repetitions. See the [final investigation](#shutdown-investigation) for the diagnosis and fix.

Local Compose smoke check with two workers and PostgreSQL used the
compiled CLI and the Go example. Killing the worker running the middle
task of `examples/recovery.json` yielded a successful run with attempt
counts 1, 2 and 1. Failed and canceled runs returned exit 3 from `wait`.
The SDK example completed two tasks. These are functional checks only.
AWS deployment was canceled.

## Final verification

December 31, 2026. Working tree over `3f26a4f`, Windows amd64, Intel Core
Ultra 7 155U, 14 logical processors, Go 1.27.5 and Docker Desktop. The
PostgreSQL 17 test service on loopback port 55439 used isolated schemas.
Set both test variables as in the [database runbook](runbook.md#reproduce-coordinator-recovery)
and use the Milestone 10 coverage command and counting method above.

Formatting, vet, module verification, regular and race suites passed.
The coverage run passed **82 top-level tests and 81 subtests**, no skips,
including 25 top-level PostgreSQL tests. Coverage was **77.4%** overall
and **82.0%** excluding generated worker bindings. Child process code
is outside the profile. Five race-enabled repetitions of selected manager,
pool, telemetry, remote and database concurrency tests passed.
[Hosted Go CI](https://github.com/Axel-Vega-Garcia/distributed-workflow-engine/actions/runs/52978173738)
passed for `255b699`. That run predates the CLI and final fixes.

### Shutdown investigation

The first command below failed twice in 600 runs before the fix. The
worker had started, but workflow cancellation could win the dispatch
callback's wait for the scheduling owner's acknowledgment. The registry
treated that error as a rejected claim and revoked the session, reporting
lost instead of canceled. A barrier test delayed Started until shutdown
and reproduced the problem without gRPC. Separating owner exit from task
cancellation fixes the ordering. Both commands then passed (600 and 100
runs respectively) without timeout or assertion changes.

```powershell
go test -race -count=200 '-cpu=1,4,14' -run '^TestDistributedShutdown$' ./cmd/coordinator
go test -race -count=100 -run '^TestShutdownDrainsLateStart$' ./internal/workflow
```

The PostgreSQL wrong-mode regression also failed before the fix. A local
startup advanced an unfinished distributed run from revision 2 to 3 before
returning an error. Mode checks now precede reconciliation.

### Final recovery checks

Use the same local setup, free ports 8080 and 9090 and run from the root.
Timings include process termination and polling. Both experiments used
independent Go processes and one forced worker kill per measured run.

```powershell
$env:DWE_TRIALS = '20'
go test -count=1 -v ./internal/postgres -run '^Test(WorkerRecovery|CounterCrashRecovery)$'
Remove-Item Env:DWE_TRIALS
go test ./internal/postgres -run '^$' -bench '^BenchmarkRecovery$' -benchmem -benchtime=1x -count=3
```

| Elapsed from kill, ms | P50 | P95 |
| --- | ---: | ---: |
| Worker loss detected, 600 ms lease | 8.40 | 17.50 |
| Replacement running | 627.05 | 684.83 |
| Replacement task completed | 1484.82 | 1630.19 |
| Workflow completed | 1510.39 | 1654.85 |
| Post-counter-commit loss detected, 900 ms lease | 11.57 | 13.27 |
| Counter workflow completed | 878.51 | 920.78 |

All 20 eligible runs recovered after worker loss during an 850 ms wait.
All 20 stale database results were rejected. The counter experiment
recovered 20/20 runs with 40 attempts, 20 increments, 20 receipt replays
and 20 rejected stale RPCs. These are observations for explicitly retryable
tasks, with no reliability guarantee outside these workloads.

The [restore benchmark](../internal/postgres/benchmark_test.go) opens the
store, checks migrations and restores 20 finished and four pending runs of
eight no-ops each. Setup and waiting for resumed work are outside the timer.
Three single-iteration samples took 99.70, 90.92 and 210.75 ms, allocating
728864, 727552 and 722544 bytes with 7351, 7354 and 7319 allocations.
The spread and sample count preclude a performance comparison.

An isolated Compose project with a fresh database volume used API port
18080 and database port 55448. Two workers completed the branching and
SDK examples. After scaling to three, all four Prometheus targets were
up. Killing the worker on the middle task of `recovery.json` produced
attempt counts 1, 2, 1 and one recovered workflow. Grafana reported a
healthy data source. All 36 expressions from 14 panels executed successfully.
The standalone in-memory demo also verified failure on loss without retry
permission. Compose shutdown retained the database volume.

## Future performance and reliability measurements

Multi-machine throughput, application workload latency and recovery under
network partitions remain unmeasured.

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
