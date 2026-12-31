# Run only after approved deployment, with the coordinator forwarded on 18080.
$ErrorActionPreference = "Stop"
$d = terraform "-chdir=$PSScriptRoot/aws" output -json deployment | ConvertFrom-Json
if ($LASTEXITCODE -or $d.cluster -notmatch '^dwe-bench-[a-z][a-z0-9]{2,11}$') { throw "Missing benchmark state" }
$dir = Join-Path $PSScriptRoot "aws/private/artifacts"
$config = Join-Path $dir "$($d.cluster).kubeconfig"
function Invoke-BenchmarkKubectl {
    kubectl --kubeconfig $config --context $d.cluster -n dwe @args
    if ($LASTEXITCODE) { throw "kubectl failed" }
}
$cluster = aws eks describe-cluster --region us-east-1 --name $d.cluster --output json | ConvertFrom-Json
$server = Invoke-BenchmarkKubectl config view --minify -o jsonpath='{.clusters[0].cluster.server}'
if (!$server -or $server -ne $cluster.cluster.endpoint -or $d.vpc -ne $cluster.cluster.resourcesVpcConfig.vpcId) {
    throw "Benchmark cluster mismatch"
}

$api = 'http://127.0.0.1:18080'
$body = @{id="scale"; tasks=@(1..32 | ForEach-Object {
    @{id="$_"; type="work"; duration_ms=250}
})} | ConvertTo-Json -Depth 5
foreach ($count in 1,2,4,8) {
    Invoke-BenchmarkKubectl scale deploy/worker "--replicas=$count"
    Invoke-BenchmarkKubectl rollout status deploy/worker --timeout=180s
    $nodes = @{}
    (Invoke-BenchmarkKubectl get nodes -o json | ConvertFrom-Json).items | ForEach-Object {
        $nodes[$_.metadata.name] = ($_.spec.providerID -split '/')[-1]
    }
    $placement = @{}
    (Invoke-BenchmarkKubectl get pods -l app=worker -o json | ConvertFrom-Json).items | Where-Object {
        !$_.metadata.deletionTimestamp
    } | ForEach-Object { $placement[$_.metadata.name] = $nodes[$_.spec.nodeName] }
    $deadline = (Get-Date).AddSeconds(60)
    do {
        Start-Sleep -Milliseconds 500
        $ids = @((Invoke-RestMethod "$api/workers" -TimeoutSec 5).workers.id)
        if ((Get-Date) -gt $deadline) { throw "Registration or port forward mismatch" }
    } until ($ids.Count -eq $count -and !($ids | Where-Object { !$placement[$_] }))
    foreach ($trial in 1..3) {
        $run = Invoke-RestMethod "$api/workflows" -Method Post -ContentType application/json -Body $body -TimeoutSec 10
        $deadline = (Get-Date).AddMinutes(2)
        do {
            Start-Sleep -Milliseconds 100
            $run = Invoke-RestMethod "$api/workflows/$($run.id)" -TimeoutSec 5
            if ((Get-Date) -gt $deadline) { throw "Workflow timed out" }
        } while ($run.status -in 'pending','running')
        if ($run.status -ne 'succeeded' -or $run.tasks.Count -ne 32) { throw "Invalid sample" }
        $rows = foreach ($task in $run.tasks) {
            $instance = $placement[$task.worker_id]
            if ($instance -notmatch '^i-[0-9a-f]+$' -or $task.attempt -ne 1) { throw "Unverified placement or retry" }
            [pscustomobject]@{
                run=$run.id; task=$task.task_id; worker=$task.worker_id; instance=$instance
                schedule_ms=([datetimeoffset]$task.assigned_at - [datetimeoffset]$task.ready_at).TotalMilliseconds
            }
        }
        $rows | Export-Csv "$dir/$($run.id).csv" -NoTypeInformation
        $machines = @($rows.instance | Sort-Object -Unique)
        if ($count -ge 2 -and $machines.Count -lt 2) { throw "Only one instance executed work" }
        $seconds = ([datetimeoffset]$run.finished_at - [datetimeoffset]$run.created_at).TotalSeconds
        $sorted = $rows.schedule_ms | Sort-Object
        [pscustomobject]@{
            replicas=$count; trial=$trial; run=$run.id; instances=($machines -join ',')
            seconds=$seconds; tasks_per_second=32/$seconds; p50_ms=$sorted[15]; p95_ms=$sorted[30]
        } | Export-Csv "$dir/runs.csv" -Append -NoTypeInformation
    }
}
Invoke-BenchmarkKubectl scale deploy/worker --replicas=2
