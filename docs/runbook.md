# Local development and operations

Run commands from the repository root in PowerShell. Use Go 1.24+ for native commands. See the [quickstart](../README.md#quickstart) for the shortest path.

## Monitoring stack in VS Code

Start Docker Desktop with Linux containers. In a Windows PowerShell terminal
at the repository root, stop any native coordinator using port 8080. Use
the same project name and database password when returning to an existing
volume. For first use choose two different URL-safe passwords and save
them privately. The following prompts keep them out of command history.

```powershell
$env:DWE_DB_PASSWORD = [Net.NetworkCredential]::new('', (Read-Host 'Database password' -AsSecureString)).Password
$env:DWE_GRAFANA_PASSWORD = [Net.NetworkCredential]::new('', (Read-Host 'Grafana password' -AsSecureString)).Password
$env:DWE_HTTP_PORT = '8080'
$env:DWE_DB_PORT = '55432'
function Invoke-WorkflowStack { docker compose -p dwe-local -f compose.yaml -f compose.monitoring.yaml @args }
Invoke-WorkflowStack config --quiet
Invoke-WorkflowStack build
Invoke-WorkflowStack up -d --wait
Invoke-WorkflowStack ps
$base = "http://127.0.0.1:$env:DWE_HTTP_PORT"
Invoke-RestMethod "$base/readyz"
(Invoke-RestMethod "$base/workers").workers
```

The [overlay](../compose.monitoring.yaml) runs two workers by default. Each
uses its container hostname as its ID and has two slots. The multi-stage
[Dockerfile](../Dockerfile) builds the two Go binaries separately and runs
each as UID 65532. Only the coordinator receives the database URL.
The database, API and monitoring UIs publish loopback ports. Worker gRPC
and metrics listeners stay inside the Compose network. Use this setup on
a trusted development host. Docker administrators can inspect environment
variables. Never publish the rendered configuration or put secrets in Git.

* Open [Grafana](http://127.0.0.1:3000/d/dwe-overview) with user `admin`
  and the Grafana password entered above. Provisioning loads the data source
  and dashboard automatically. Allow a few seconds after startup.
* Open [Prometheus targets](http://127.0.0.1:9091/targets). Expect one
  coordinator and one target per worker. DNS discovery refreshes every
  five seconds. In [Prometheus](http://127.0.0.1:9091), query
  `dwe_tasks_finished_total{status="succeeded"}` for cumulative throughput
  counts or `rate(dwe_tasks_finished_total{status="succeeded"}[1m])` for tasks/s.

### Scale and observe recovery

Continue in the same terminal. Wait for two scrapes before submitting work
so the rate panels have a baseline. The following commands scale to three
workers, submit the recovery example and kill only the project worker
currently running the five-second middle task.

```powershell
Invoke-WorkflowStack up -d --scale worker=3 --no-deps worker
Start-Sleep -Seconds 12
$id = (Invoke-RestMethod -Method Post -Uri "$base/workflows" -ContentType 'application/json' -InFile '.\examples\recovery.json').id
$url = "$base/workflows/$id"
do {
    Start-Sleep -Milliseconds 100
    $run = Invoke-RestMethod $url
} while ($run.status -eq 'running' -and $run.tasks[1].status -ne 'running')
$worker = $run.tasks[1].worker_id
$target = @(Invoke-WorkflowStack ps -q worker | Where-Object { $worker -and $_.StartsWith($worker) })
if ($target.Count -ne 1 -or $run.tasks[1].status -ne 'running') { throw 'No active demo worker' }
docker kill $target[0]
do {
    Start-Sleep -Milliseconds 500
    $run = Invoke-RestMethod $url
    $run.tasks | Format-Table task_id, status, attempt, worker_id
} while ($run.status -eq 'running')
Invoke-WorkflowStack logs --tail 20 coordinator
Invoke-WorkflowStack up -d --scale worker=2 --no-deps worker
```

Expect attempts 1, 2 and 1. Watch worker capacity fall and the retries,
recovered tasks and recovered workflows counters increase. Fast transitions
may occur entirely between scrapes. The dashboard uses one-minute rates,
five-minute increases and histogram bucket estimates. Rate functions
handle process counter resets. A quiet interval can have no percentile data.
For the separate effect replay test see [counter recovery](#reproduce-the-counter-crash-in-vs-code).

```powershell
Invoke-WorkflowStack down
```

This retains PostgreSQL history. Avoid `down -v`. The monitoring containers
use ephemeral storage. Recreating them reloads provisioning and starts fresh
time series. Plain `docker compose up` still starts just the database.

### Operational signals

Native builds use loopback. The coordinator defaults to
`-metrics-addr 127.0.0.1:9464`. Each native worker can opt in with a different
address such as `-metrics-addr 127.0.0.1:9465`. Scrape `GET /metrics` there.
An empty address disables the listener. Leave `DWE_CONTAINER` unset outside
Docker. JSON logs carry execution, task and worker identifiers for diagnosis.
Metrics aggregate bounded statuses without identifiers. Logical outcomes
count once per task, while attempt counters include replacement work.
Scheduling measures ready to grant or local dispatch. Assignment latency
measures remote grant to observed start. Successful retries count as
recovery, including retries of known failures. Duplicate suppression counts
committed replay responses. Database pool utilization includes the pinned writer.

`GET /healthz` confirms HTTP liveness. `GET /readyz` returns 503 during
shutdown, after a detected storage failure or when workflow slots are full.
In PostgreSQL mode it also checks the advisory-lock connection with a
one-second budget including writer queueing. It does not require workers.
If that session dies, restore the database and restart the coordinator.

## Local Kubernetes in VS Code

Use Docker Desktop with Linux containers, kubectl with Kustomize and kind
(tested with 0.30.0). The repository root [Kustomization](../kustomization.yaml)
packages the existing monitoring files as ConfigMaps. [k8s](../k8s) contains
one file per service. Unlike Compose, Kubernetes provides pod replacement,
internal Services, readiness-based routing and a PVC. No host ports are
published. Use a trusted, isolated local cluster since internal HTTP and
gRPC lack authentication. Secrets are accessible to cluster administrators.

Run from the repository root in PowerShell. Install kind and kubectl on PATH.
Keep the kubeconfig separate from other clusters. Skip creation for an existing cluster.

```powershell
$env:KUBECONFIG = "$env:TEMP\dwe8.config"
# First use on a new machine only, with kind installed
kind create cluster --name dwe8 --wait 120s
kubectl --context kind-dwe8 create namespace dwe
foreach ($name in 'database','grafana') {
    kubectl --context kind-dwe8 -n dwe create secret generic $name --from-literal=password=$([guid]::NewGuid().ToString('N'))
}
```

Use distinct URL-safe passwords. Keep the database Secret with the PVC.
On subsequent runs set KUBECONFIG as above and continue
here. Skip builds and image loading if already loaded and unchanged.

```powershell
kubectl config use-context kind-dwe8
docker build --build-arg SERVICE=coordinator -t dwe-coordinator:m8 .
docker build --build-arg SERVICE=worker -t dwe-worker:m8-reconnect .
kind load docker-image --name dwe8 dwe-coordinator:m8 dwe-worker:m8-reconnect
kubectl -n dwe apply -k . --dry-run=server
kubectl -n dwe apply -k .
kubectl -n dwe rollout status statefulset/postgres
kubectl -n dwe wait deploy --all --for=condition=Available --timeout=180s
kubectl -n dwe get pods,pvc
kubectl -n dwe port-forward svc/coordinator 18080:8080
```

Public upstream images pull on first start. The coordinator may restart
while PostgreSQL initializes. When rebuilding an unchanged tag, restart
that Deployment after loading the image. For each additional terminal
set `$env:KUBECONFIG = "$env:TEMP\dwe8.config"` first. Run each port
forward in its own terminal and restart it after pod replacement.

```powershell
kubectl -n dwe port-forward svc/prometheus 19091:9090
kubectl -n dwe port-forward svc/grafana 13000:3000
```

Open [Prometheus targets](http://127.0.0.1:19091/targets) and
[Grafana](http://127.0.0.1:13000/d/dwe-overview). Sign in as `admin`.
Copy the password locally and clear the clipboard after use.

```powershell
$env:KUBECONFIG = "$env:TEMP\dwe8.config"
$encoded = kubectl -n dwe get secret grafana -o jsonpath='{.data.password}'
Set-Clipboard ([Text.Encoding]::UTF8.GetString([Convert]::FromBase64String($encoded)))
$api = 'http://127.0.0.1:18080'
kubectl -n dwe scale deployment/worker --replicas=4
(Invoke-RestMethod "$api/workers").workers
$run = Invoke-RestMethod "$api/workflows" -Method Post -ContentType application/json -InFile examples/parallel.json
Start-Sleep 7
(Invoke-RestMethod "$api/workflows/$($run.id)").tasks | Format-Table task_id,status,worker_id
# Isolated test cluster only. Scales through 1/2/4/8, returns to two,
# then force-deletes a busy worker in each recovery trial.
python scripts/kube_bench.py --failures 3
```

The Python 3.11+ script requires the coordinator forward above and the
dedicated kind-dwe8 cluster. Watch retries and recovery in Grafana.
Forced deletion does not confirm process death. Only tasks explicitly
allowing uncertain retries are eligible. Each worker uses its pod hostname
and two slots (edit worker-settings in kustomization.yaml and reapply).
The headless worker Service supplies DNS A records to Prometheus without
API permissions. Worker readiness requires an accepted session. Workers
drain local handlers and retry registration after disconnects.

One Recreate coordinator runs migrations and holds the database lock.
Graceful shutdown requests cancellation, so drain before maintenance.
Abrupt loss invokes durable reconciliation. The single PostgreSQL 17
StatefulSet uses the default StorageClass and a 1 GiB claim. Neither
component provides high availability. After PostgreSQL replacement wait
for readiness and run `kubectl -n dwe rollout restart deployment/coordinator`.
If the admission limit is reached the coordinator Service can also lose
its ready endpoint. Monitoring history is ephemeral.

Stop forwards with Ctrl+C. In the dedicated cluster, stop idle services
without deleting storage, then reapply the Kustomization to resume.

```powershell
kubectl --context kind-dwe8 -n dwe scale deploy --all --replicas=0
kubectl --context kind-dwe8 -n dwe wait --for=delete pods -l app=coordinator --timeout=60s
kubectl --context kind-dwe8 -n dwe scale statefulset/postgres --replicas=0
```

Deleting the namespace, claim or kind cluster can destroy the database.

## Durable execution with PostgreSQL

Use Docker Compose and PowerShell for development. The [Compose service](../compose.yaml)
starts only PostgreSQL 17, bound to loopback, with a named data volume. See
[.env.example](../.env.example) for the variable names. Choose a random URL-safe
password on first setup and keep it in a password manager. Reuse it with the
same volume. The Go binaries read the process environment directly.

```powershell
$env:DWE_DB_PASSWORD = [Net.NetworkCredential]::new('', (Read-Host 'Database password' -AsSecureString)).Password
$env:DWE_DB_PORT = '55432'
docker compose up -d --wait
$env:DWE_DATABASE_URL = "postgres://workflow:$($env:DWE_DB_PASSWORD)@127.0.0.1:$($env:DWE_DB_PORT)/workflow?sslmode=disable"
go run ./cmd/coordinator -storage postgres -migrate-only
go run ./cmd/coordinator -storage postgres -mode distributed -worker-wait 30s
```

Start each worker in its own terminal with `go run ./cmd/worker -id w1`
and `go run ./cmd/worker -id w2`. Use the [distributed demo](#distributed-windows-demo)
submission and status commands below. For local handlers, start the coordinator
with just `-storage postgres`. Ctrl+C requests cancellation and drains work.
Stop the database with `docker compose down` to retain its volume.

### Reproduce coordinator recovery

Stop any coordinator and leave PostgreSQL running. The tests create and drop
random schemas using a test role with schema creation privileges. Use a
development database only. The URL must point directly at PostgreSQL.

```powershell
$env:DWE_TEST_DATABASE_URL = $env:DWE_DATABASE_URL
go test -count=1 ./internal/postgres
$env:DWE_PROCESS_TESTS = '1'
go test -count=1 -v ./internal/postgres -run '^TestCoordinatorCrash$'
Remove-Item Env:DWE_PROCESS_TESTS
```

See [durability and recovery](architecture.md#durability-and-restart) for commit boundaries.

The [process test](../internal/postgres/restart_test.go) builds both binaries,
uses ports 8080 and 9090 and kills the coordinator without a graceful drain.
First it runs a chain with only a `noop` worker. After restart a `work` worker
joins and the unassigned second task can run. Next it kills the coordinator
during an assigned five-second task. The second restart must report that task
as lost, skip its dependent and preserve both workflows' first completions.
The test checks assignment IDs, timestamps and database history.

## Attempts, leases and retries

Each logical task has one current attempt in its HTTP snapshot. PostgreSQL
[migration 002](../internal/postgres/migrations/002_attempts.sql) preserves old
assignment IDs and records each new attempt in a separate `assignments` row,
including local executions. The task's increasing `attempt` number is its
fencing token. A remote worker echoes this number, the random assignment
ID, run ID, task ID and session ID. Only the current claim can complete
or renew. Worker binaries and coordinator should be rebuilt together.

Set the following optional task fields as in [recovery.json](../examples/recovery.json).

| Field | Meaning and limits |
| --- | --- |
| `timeout_ms` | Execution timeout up to 3,600,000 ms. Zero or omitted keeps the 30 s remote deadline and no local deadline. Local handlers must cooperate with context cancellation. |
| `retry.max_attempts` | Includes the first attempt. Zero, one or omitted means one attempt. Configure 2–100 and at least one retry category to enable retries. |
| `retry.retry_failures` | Opt into retries after reported handler failures. A handler wrapping `workflow.ErrPermanent` always stops retries. |
| `retry.retry_uncertain` | Opt into replay after disconnect, timeout, lease loss or coordinator crash. Use only when duplicate execution is safe. |
| `retry.initial_delay_ms`, `retry.max_delay_ms` | Defaults of 100 and 30,000 ms. Zero selects the default. Initial must be at most the maximum, which cannot exceed one hour. |
| `retry.jitter_percent` | 0–100, default 0. Randomly reduce the capped exponential delay by up to this percentage. |

After attempt N, backoff doubles N−1 times. The owner commits the outcome
and `next_attempt_at` together. A `retry_wait` task frees its slot and leaves
dependents blocked. For uncertain work, replacement also waits until the
previous lease deadline. A restored coordinator revokes orphaned attempts
under its advisory lock, honors saved retry times, then reserves a fresh
compatible worker and commits the new fence before sending work. Unavailable
capacity still obeys `-worker-wait`. Exhaustion fails the workflow. Cancellation
clears pending retries. Inspect all attempts with the following query.

```sql
SELECT execution_id, task_id, attempt_no, id, worker_id, session_id, status,
       assigned_at, started_at, lease_until, finished_at, error_message,
       retryable, retry_at
FROM assignments ORDER BY execution_id, task_id, attempt_no;
```

Workers send `-heartbeat 1s` by default. The coordinator tracks the last
heartbeat and last accepted message in `GET /workers`. It evicts silent
sessions after `-worker-timeout 5s`, including open streams. A replacement
worker may reuse the name after eviction and receives a new session.
Each active task sends separate renewals every third of its `-lease 3s`.
Health and lease durations range from 100 ms to one hour. Use whole
milliseconds for leases and heartbeats. Heartbeats must be at least 25 ms
and at most half the health timeout.

Timers track live claims without scanning history. A lease expiry retires
the session and may interrupt its other claims. Task deadlines trigger
cancellation independently of renewals. PostgreSQL checks the previous
lease against its clock and the ownership revision in the same transaction
as updates. PostgreSQL timestamps grants and renewals from the remaining
duration and returns the stored deadline. The registry uses local timers
to reject late messages. Keep clocks synchronized for restart scheduling,
retry timestamps and comparisons between hosts. Retries give **at-least-once**
execution semantics within a finite attempt budget. Fencing protects engine
state. A stale worker can still produce external effects. Use an idempotent
operation or an external system that checks ownership.

### Worker crash recovery in VS Code

Open a PowerShell terminal at the repository root. Follow the PostgreSQL
setup above through `-migrate-only`, leaving ports 8080 and 9090 free.
Run the following in the same terminal.

```powershell
$env:DWE_TEST_DATABASE_URL = $env:DWE_DATABASE_URL
$env:DWE_PROCESS_TESTS = '1'
$env:DWE_TRIALS = '1'
go test -count=1 -v ./internal/postgres -run '^TestWorkerRecovery$'
Remove-Item Env:DWE_TRIALS, Env:DWE_PROCESS_TESTS
```

The test builds independent executables, submits a chain, forcibly kills
the worker running the middle task and checks that another worker finishes
attempt two. It also exercises exhaustion, unsafe loss and coordinator restart.
Use 20 trials for the [recorded experiment](benchmarks.md).

For an interactive run, use the durable distributed coordinator from the
setup above. Open three more VS Code PowerShell terminals at the repository
root. In terminal 2 run `go run ./cmd/worker -id first -types noop,work`.
In terminal 3 run `go run ./cmd/worker -id second -types noop,work`.
In terminal 4 run the following commands.

```powershell
$base = 'http://127.0.0.1:8080'
$id = (Invoke-RestMethod -Method Post -Uri "$base/workflows" -ContentType 'application/json' -InFile '.\examples\recovery.json').id
do {
    $run = Invoke-RestMethod "$base/workflows/$id"
    $run.tasks | Format-Table task_id,status,attempt,worker_id,assignment_id,next_attempt_at
    Start-Sleep -Milliseconds 400
} while ($run.status -eq 'running')
```

Press Ctrl+C in the terminal matching the running `process` worker during
its five-second wait. Expect `prepare` to stay at attempt one, `process`
to move through retry wait to attempt two and `publish` to run once.

## Transactional counter demo

The distributed PostgreSQL coordinator supports one additional task type,
`increment`. Its `name` is a nonblank counter name of at most 128 bytes.
Its task ID can be up to 512 bytes. One logical operation adds one to the
named counter. Use the [example definition](../examples/counter.json).

### Reproduce the counter crash in VS Code

Use a PowerShell terminal at the repository root. Follow the [PostgreSQL
setup](#durable-execution-with-postgresql) through `-migrate-only` and leave
ports 8080 and 9090 free. Run these commands in the same terminal.

```powershell
$env:DWE_TEST_DATABASE_URL = $env:DWE_DATABASE_URL
$env:DWE_PROCESS_TESTS = '1'
$env:DWE_TRIALS = '1'
go test -count=1 -v -run '^TestCounterCrashRecovery$' ./internal/postgres
Remove-Item Env:DWE_TRIALS, Env:DWE_PROCESS_TESTS
```

The test launches the coordinator and independent worker processes. A
test-only interceptor pauses the first worker after its counter RPC returns
and before it can send completion. The test queries PostgreSQL, kills that
worker, waits for the replacement and rechecks the counter and receipts.
Expect two attempts, one increment and one replay. The test also kills a
worker before the RPC, restarts a coordinator after commit and measures
silent streams. Use `DWE_TRIALS=20` for the [experiment](benchmarks.md).
Each run drops its isolated schema on exit.

For an interactive increment, start the distributed PostgreSQL coordinator
from the setup section. In a second terminal run
`go run ./cmd/worker -id counter-worker -types increment`. In a third terminal, set the same `DWE_DB_PASSWORD` and `DWE_DB_PORT` as for database setup, then run

```powershell
$base = 'http://127.0.0.1:8080'
$run = Invoke-RestMethod -Method Post -Uri "$base/workflows" -ContentType 'application/json' -InFile '.\examples\counter.json'
(Invoke-RestMethod "$base/workflows/$($run.id)").tasks
while ((Invoke-RestMethod "$base/workflows/$($run.id)").status -eq 'running') { Start-Sleep -Milliseconds 200 }
docker compose exec postgres psql -U workflow -d workflow -c "SELECT * FROM counters; SELECT * FROM counter_operations;"
```

## Distributed Windows demo

Open four PowerShell terminals in VS Code at the repository root. Stop any
existing coordinator first. The checked-in Go bindings allow a normal build
without installing a protocol compiler.

Start the coordinator in terminal 1.

```powershell
go run ./cmd/coordinator -mode distributed -grpc-addr 127.0.0.1:9090 -workers 4 -max-workflows 4 -worker-wait 15s
```

Start the first worker in terminal 2.

```powershell
go run ./cmd/worker -id alpha -capacity 2 -types noop,work,fail -grpc-addr 127.0.0.1:9090
```

Start the second worker in terminal 3. Each connected worker must have a
distinct ID. Each advertises 1–256 execution slots and a subset of the
built-in handlers. Omitting `-types` enables `noop,work,fail`. Explicitly
include `increment` to advertise the PostgreSQL operation.

```powershell
go run ./cmd/worker -id beta -capacity 2 -grpc-addr 127.0.0.1:9090
```

In terminal 4, confirm both workers are connected and submit the fork/join demo.

```powershell
$base = 'http://127.0.0.1:8080'
function Start-WorkerDemo {
    $run = Invoke-RestMethod -Method Post -Uri "$base/workflows" -ContentType 'application/json' -InFile '.\examples\parallel.json'
    "$base/workflows/$($run.id)"
}
(Invoke-RestMethod "$base/workers").workers | Format-Table id, capacity, task_types
$url = Start-WorkerDemo
do {
    $state = Invoke-RestMethod $url
    $state.tasks | Format-Table task_id, status, worker_id, assignment_id
    (Invoke-RestMethod "$base/workers").workers | ConvertTo-Json -Depth 5
    if ($state.status -eq 'running') { Start-Sleep -Milliseconds 500 }
} while ($state.status -eq 'running')
```

To demonstrate disconnection, run `$url = Start-WorkerDemo` again. Press
Ctrl+C in terminal 2 **while its five-second waits are running**. Inspect
the result in terminal 4.

```powershell
(Invoke-RestMethod $url).tasks | Format-Table task_id, status, worker_id, error_message
(Invoke-RestMethod "$base/workers").workers
```

Expect unconfirmed assignments on the disconnected worker to become
`lost`, outstanding siblings to receive cancellation, and the merge to
be skipped. If the tasks already finished, restart the worker and repeat.
Restarting a worker creates a new session and does not replay old work.
For a repeatable process test with its own coordinator and two workers,
stop all three terminals' processes and run `python scripts/distributed.py --demo`.
This stops one of its own worker processes during the second run.

### Generate bindings and reproduce benchmarks

The Go modules pin gRPC v1.79.3 for streaming and protobuf v1.36.11 for
serialization. PostgreSQL uses pgx v5.8.0.
On Windows x64, the generation script downloads and verifies protoc 33.5,
installs protoc-gen-go v1.36.11 and protoc-gen-go-grpc v1.6.1 in a temporary
tool directory, and regenerates both bindings from the repository root.

```powershell
.\scripts\generate.ps1
go mod verify
go test -race ./...
```

For the independent-process comparison, stop the demo first. Use Python
3.11+ with its standard library. The script builds temporary binaries,
uses ports 8080 and 9090, and stops only the processes it started.

```powershell
python scripts/distributed.py --repetitions 11
```

See [measurements](benchmarks.md) for timings and limitations.

## Local Windows demo

Open two PowerShell terminals in VS Code at the repository root. Use Go
1.24 or newer. In the first terminal, start the localhost-only coordinator.

```powershell
go run ./cmd/coordinator -max-workflows 4 -workers 1
```

In the second terminal, run this block. The [parallel demo](../examples/parallel.json)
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

Repeat the GET or list command to see terminal states. These [local examples](../examples)
use only `noop` (immediate success), `work` (a cancelable five-second wait)
and `fail` (intentional error). The branching example joins two successful
branches. The failure example skips the blocked task. No user code is executed.

Press Ctrl+C in the first terminal to stop. HTTP shutdown and workflow
cancellation share a five-second deadline. Memory mode loses history on exit.

## Workflow API

| Method and path | Successful response |
| --- | --- |
| `GET /readyz` | 200 when accepting work, 503 otherwise |
| `GET /healthz` | 200 with plain text `ok` |
| `POST /workflows` | 202 with a server-generated `id` and a `Location` header |
| `GET /workflows` | 200 with an `executions` array of summaries in coordinator order |
| `GET /workers` | Distributed mode only. Returns worker IDs, sessions, types, capacities and current assignments. |
| `GET /workflows/{id}` | 200 with an execution snapshot and its `tasks` |
| `POST /workflows/{id}/cancel` | 202 with the `id` once cancellation is requested. Send an empty body. |

Submit one JSON definition with an `id` and nonempty `tasks`. Each task
needs an `id` and `type`. Use `depends_on` for prerequisite IDs and optional
`name` fields for readability. For `work`, optional `duration_ms` accepts
1–5000 milliseconds. Zero or omission selects five seconds. The URL uses the returned execution ID.
Timestamps are RFC 3339. A zero timestamp (year 0001) indicates an event
that has not occurred. Failures include `error_message`.

Workflow errors use `{"error":"..."}`. Malformed JSON, unknown fields or
nonempty cancellation bodies return 400. Other responses include 404 for
missing executions, 405 for unsupported methods, 409 for repeated or terminal
cancellation, 413 above 1 MiB, 422 for invalid definitions or unknown task
types, 429 when all slots are occupied, and 503 during shutdown or storage failure.
There is no waiting queue for excess submissions.

The [manager](../internal/workflow/manager.go) owns a context and scheduling
goroutine per accepted run. Disconnecting the client does not cancel execution.
One lock protects admission and registry membership. Each execution has its
own lock for transitions and snapshot copies. A list contains individually
consistent summaries. Completed records remain in memory until exit, so
history can grow without bound. Keep this unauthenticated demo on localhost.

Both `-max-workflows` and `-workers` must be positive. The coordinator can track up to
`max-workflows × workers` concurrent tasks (16 by default). Each pool is capped by its workflow's
task count. Dependencies may reduce actual parallelism. A run holds its
workflow slot through cancellation and worker cleanup.
