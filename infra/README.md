# Two-node AWS benchmark

**Deployment canceled.** The Terraform and Kubernetes configuration was
validated offline and on local infrastructure. No AWS resources were
provisioned. The cloud commands below are reference material only.
Local use requires no AWS account. These procedures assume a single operator, disposable test data and a
dedicated AWS sandbox account. Never use the Shoulder profile, backend,
VPC, cluster, roles, repositories, workloads or data.

## Design

* [Terraform](aws) pins CLI 1.14.3 and AWS provider 6.28.0 with a signed
  dependency lock. `versions.tf` guards account, region, name and operator
  IPv4 /32. `network.tf` creates a fresh 10.74.0.0/16 VPC. `eks.tf` and
  `iam.tf` define EKS 1.36, add-ons, roles, launch template and a fixed
  managed group. `data.tf` creates two immutable ECR repositories and RDS.
  `outputs.tf` exposes identifiers and the managed secret ARN only.
* Two On-Demand AL2023 x86 nodes in us-east-1a provide 4 vCPU and 8 GiB
  combined. Each has encrypted gp3, IMDSv2 and hop limit 1. Nodes use one
  [public subnet](https://docs.aws.amazon.com/eks/latest/userguide/network-reqs.html)
  for outbound pulls, with public IPv4 and an internet gateway. No SSH key,
  internet ingress rule, load balancer, NAT, bastion or public workload
  endpoint. EKS supplies its cluster security group with internal self
  traffic and outbound access. The private API handles node traffic.
  The TLS public Kubernetes management API allows only the operator /32
  and requires IAM authentication. The creator is cluster admin. Use a
  dedicated short-lived federated role and the same role for kubectl.
* Two private subnets in zones a and b have local routing only. RDS
  PostgreSQL 17 runs in a, Single-AZ, encrypted 20 GiB gp3. Its security
  group accepts TCP 5432 only from this cluster's security group. RDS
  [manages the master secret](https://docs.aws.amazon.com/AmazonRDS/latest/UserGuide/rds-secrets-manager.html).
  [Bootstrap](bootstrap.yaml) uses the master once via a temporary Kubernetes
  Secret, creates a separate login owning only the dwe schema and removes
  bootstrap resources on exit. The coordinator uses a random application
  password in a Kubernetes Secret and `sslmode=verify-full` with the
  [regional CA bundle](https://docs.aws.amazon.com/AmazonRDS/latest/UserGuide/UsingWithRDS.SSL.html).
  Its normal startup runs migrations 001–003. No worker gets database
  credentials. App and Grafana secrets last until teardown. Rotate them
  separately for longer use. Restrict cluster admin, exec, secret and
  workload creation access. Do not log secret values.
* The node role has worker permissions and ECR pull access to these two
  repositories and the [AWS EKS add-on registry](https://docs.aws.amazon.com/eks/latest/userguide/add-ons-images.html).
  The VPC CNI gets its own OIDC trust bound to kube-system/aws-node.
  No application AWS role or mounted service account token. The CNI
  [enforces network policies](https://docs.aws.amazon.com/eks/latest/userguide/cni-network-policy-configure.html).
  [Rules](k8s/policy.yaml) isolate ingress and egress, allowing CoreDNS,
  worker gRPC, coordinator database access, Prometheus scrapes and Grafana
  queries. Keep the database subnet CIDRs aligned with those policies.
  Verify CNI enforcement on AWS before using the cluster. Default CNI
  startup can briefly allow traffic as rules converge.
* [Cloud overlay](k8s/kustomization.yaml) reuses the local app and
  monitoring bases. It omits local PostgreSQL and spreads workers by
  hostname with maximum skew one and two required domains. A missing node
  can leave replicas pending. One Recreate coordinator retains the
  advisory lock, health endpoints, bounded shutdown and 16 task slots.
  Workers have two slots each. DNS discovers worker pods. Existing
  resource requests and limits are in [k8s](../k8s). External monitoring
  images still require registry access. Use only port forwards. HTTP,
  worker RPCs and metrics assume trusted peers and lack application-level
  transport security. Network policy does not authenticate peers.
* One AZ minimizes inter-zone workload traffic. No coordinator, database
  or AZ high availability, backups, final snapshot, durable monitoring,
  autoscaling or production access controls. Graceful coordinator exit
  cancels active work. Drain before replacing it. This is unsuitable for
  persistent or sensitive data.

## Estimated costs

Public US East (N. Virginia) rates checked December 31, 2026, USD,
Linux On-Demand, no discounts, credits or free allowances. AWS regional
catalog SKUs take precedence over generic example prices. The
[EC2 CSV](https://pricing.us-east-1.amazonaws.com/offers/v1.0/aws/AmazonEC2/current/us-east-1/index.csv)
was published December 29 and the
[RDS CSV](https://pricing.us-east-1.amazonaws.com/offers/v1.0/aws/AmazonRDS/current/us-east-1/index.csv)
December 18. These URLs track current rates. Refresh before planning.

| Item | Unit rate and quantity | 30 days |
| --- | --- | ---: |
| [EKS standard support](https://aws.amazon.com/eks/pricing/) | 1 × $0.10/h | $72.00 |
| EC2 NN4EGUUQRWVYP98C | 2 × t3.medium × $0.0416/h | $59.904 |
| EC2 root gp3 JG3KUJMBRGHV3N8G | 40 GiB × $0.08/month | $3.20 |
| [Public IPv4](https://aws.amazon.com/vpc/pricing/) | 2 × $0.005/h | $7.20 |
| RDS 9HPEGXQTDDGH53C9 | db.t4g.micro × $0.016/h | $11.52 |
| RDS gp3 KYVYY29G957PKY3B | 20 GiB × $0.115/month | $2.30 |
| [Private ECR](https://aws.amazon.com/ecr/pricing/) | assumed 1 GB combined × $0.10/month | $0.10 |
| [Secrets Manager](https://aws.amazon.com/secrets-manager/pricing/) | 1 × $0.40/month plus 10 illustrative API calls at $0.05/10,000 | $0.40005 |

Approximation using 720 hours/month: hours × ($0.2092 + $6/720) +
$0.00005. Monthly proration and billing minimums may differ.

| Lifetime | Managed EKS | Two EC2 nodes running k3s |
| --- | ---: | ---: |
| 4 h | $0.87 | $0.47 |
| 24 h | $5.22 | $2.82 |
| 7 days | $36.55 | $19.75 |
| 30 days | $156.62 | $84.62 |

The k3s estimate removes the control plane fee, assumes one schedulable
server and one agent and holds everything else constant. It saves $0.40
over four hours but places control plane work on a benchmark node and
requires managing patching, credentials, recovery and networking. Choose
EKS for one four-hour window including setup and teardown. Set a billing
alert and a separate teardown reminder. Neither caps spending.

No chargeable data transfer or surplus CPU credits are modeled. Count
internet egress, inter-AZ control traffic, API calls beyond the estimate,
temporary replacement nodes, taxes and retained resources separately.
Sustained bursts can add [EC2 T3 Linux $0.05](https://aws.amazon.com/ec2/pricing/on-demand/)
and [RDS T4g $0.075](https://aws.amazon.com/rds/postgresql/pricing/)
per surplus vCPU-hour. Check [standard version support](https://docs.aws.amazon.com/eks/latest/userguide/kubernetes-versions.html)
and available add-ons before approval. EKS extended support would be
$0.60/h. This configuration selects standard support. Scaling pods to zero
leaves EKS, EC2, IPs, disks, RDS, images and the secret billable.
Stopping RDS alone still incurs storage costs.

## Review now

Use PowerShell from the repository root in VS Code. Install Terraform
1.14.3, Python 3.11+, kubectl compatible with EKS 1.36, Docker Desktop
(Linux amd64) and AWS CLI v2 for authenticated steps. Use tools installed on PATH.
Use one PowerShell session unless specified.

```powershell
& ./infra/prepare.ps1
terraform -chdir=infra/aws fmt -check -recursive
terraform -chdir=infra/aws init -lockfile=readonly
terraform -chdir=infra/aws validate
terraform -chdir=infra/aws test
python -m unittest discover -s infra -v
python infra/benchmark.py render 123456789012 dwe-bench-fixture f0cc0cd | kubectl --context kind-dwe8 -n dwe apply --dry-run=server --validate=strict -f -
kubectl --context kind-dwe8 -n dwe create --dry-run=server --validate=strict -f infra/bootstrap.yaml
kubectl --context kind-dwe8 -n dwe apply --dry-run=server -k .
```

Use the local kind kubeconfig from the [local setup](../docs/runbook.md#local-kubernetes-in-vs-code)
for dry runs. Tests mock the AWS provider and run plan-only assertions.
Placeholder ECR addresses validate structure only. Never deploy that render.

### Account and plan

Use an approved dedicated sandbox profile and fresh local state. No shared
state, resource imports or default account. Check for inherited AWS
environment credentials and remove overrides before using SSO. Stop on
any command failure or identity mismatch. Never send credentials in chat.
The deployment identity needs the scoped resource creation, tagging,
service-linked role creation if required, role passing and remove permissions
for this stack. After approval it needs ECR push and read access to only
the generated RDS secret. Use an isolated account for IAM and EKS operations
that cannot be limited by resource name. No AWS keys belong in Terraform.

```powershell
$env:AWS_PROFILE = 'dwe-sandbox'
$env:AWS_REGION = 'us-east-1'
# Requires a separately configured, authorized sandbox profile.
aws sts get-caller-identity --profile dwe-sandbox
if ($LASTEXITCODE) { throw "Sign in before proceeding" }
```

Confirm the dedicated account and role locally before using the following
queries. Check actual headroom against current usage, including four free
Standard On-Demand vCPUs. A successful plan cannot verify permission to
create or destroy every resource.

```powershell
aws ec2 describe-instance-type-offerings --location-type availability-zone --filters "Name=instance-type,Values=t3.medium" "Name=location,Values=us-east-1a"
foreach ($service in 'eks','ec2','vpc','rds') {
    aws service-quotas list-service-quotas --service-code $service --query "Quotas[].[QuotaName,Value]" --output table
}
aws eks describe-cluster-versions --cluster-versions 1.36
aws rds describe-orderable-db-instance-options --engine postgres --db-instance-class db.t4g.micro --query "OrderableDBInstanceOptions[?starts_with(EngineVersion,'17.')].EngineVersion"
$inputFile = 'infra/aws/private/benchmark.tfvars'
if (!(Test-Path $inputFile)) { Copy-Item infra/aws/terraform.tfvars.example $inputFile }
code --wait $inputFile
if ((terraform -chdir=infra/aws workspace show) -ne 'default') { throw "Wrong workspace" }
terraform -chdir=infra/aws plan -input=false -var-file=private/benchmark.tfvars -out=private/review.tfplan
if ($LASTEXITCODE) { throw "Plan failed" }
terraform -chdir=infra/aws show private/review.tfplan
```

In the editor set the verified account_id, unique suffix and actual static
egress IPv4 /32 as admin_cidr following terraform.tfvars.example. Keep
the suffix unchanged for the lifetime of the experiment.
Check node offerings and quotas in us-east-1a, availability of us-east-1b
and private DNS, plus EKS add-on compatibility. Expect only new benchmark
resources and no changes to existing objects. Reject collisions. Terraform
uses local state at `infra/aws/private/terraform.tfstate`. The Windows
preparation script restricts a new private directory to the current user
and SYSTEM. It stops if it detects legacy state. Never switch backends
mid-run or lose the state file. Protect the directory on encrypted storage,
restrict ACLs, avoid cloud sync, use one writer and securely back up state
until teardown is verified. State, backups and saved plans can contain
sensitive values even when outputs are redacted. Only the provider lock
and synthetic example belong in Git. For team use, first arrange dedicated
encrypted, locked state. **Stop for approval here.**

## Only after separate approval

The commands below are a proposed procedure and were not run during
Milestone 9. Review a new plan if configuration, state, caller or network
has changed. Confirm the approval includes costs, publication of the two
private images, benchmark workload and eventual destruction of this exact
stack. Build from a reviewed revision with unchanged application inputs.
Use a terminal without transcripts or credential debugging. Stop on any nonzero native exit code.

### Provision and publish

```powershell
terraform -chdir=infra/aws apply private/review.tfplan
if ($LASTEXITCODE) { throw "Provisioning incomplete. Inspect state before retrying." }
$d = terraform -chdir=infra/aws output -json deployment | ConvertFrom-Json
$account = aws sts get-caller-identity --query Account --output text
if (!$account -or $account -ne $d.account -or $d.cluster -notmatch '^dwe-bench-[a-z][a-z0-9]{2,11}$') { throw "Wrong deployment" }
$dir = Join-Path (Get-Location) 'infra/aws/private/artifacts'
New-Item -ItemType Directory -Force $dir | Out-Null
$env:KUBECONFIG = Join-Path $dir "$($d.cluster).kubeconfig"
aws eks update-kubeconfig --region $d.region --name $d.cluster --alias $d.cluster --kubeconfig $env:KUBECONFIG
kubectl --context $d.cluster get nodes -o wide
kubectl --context $d.cluster -n kube-system get pods
aws eks describe-addon --cluster-name $d.cluster --addon-name vpc-cni --query addon.configurationValues
$tag = git rev-parse HEAD
if (!$tag -or (git status --porcelain -- Dockerfile .dockerignore cmd internal api go.mod go.sum)) { throw "Review the image inputs" }
$tag | Set-Content -Encoding ascii "$dir/release-tag.txt"
$registry = "$account.dkr.ecr.us-east-1.amazonaws.com"
aws ecr get-login-password --region us-east-1 | docker login --username AWS --password-stdin $registry
if ($LASTEXITCODE) { throw "Registry login failed" }
try {
    foreach ($svc in 'coordinator','worker') {
        $image = "$($d.repositories.$svc):$tag"
        docker build --platform linux/amd64 --provenance=false --sbom=false --build-arg "SERVICE=$svc" -t $image .
        if ($LASTEXITCODE) { throw "Build failed" }
        docker push $image
        if ($LASTEXITCODE) { throw "Push failed" }
    }
} finally { docker logout $registry }
```

Wait for exactly two Ready EC2 nodes and healthy add-ons. Check that
`enableNetworkPolicy` is true. Use the original federated identity.
Docker logout removes the login for this dedicated registry. Do not
overwrite immutable tags or push any secrets.

### Initialize and deploy

Run bootstrap only once on a fresh namespace and database. It checks
account, cluster endpoint and VPC, creates the namespace, installs network
policy, downloads the regional CA and sends secret values to kubectl on
stdin. The RDS master secret is read in memory by the operator tool and
temporarily available to a non-root setup Job. The Job uses psql's
client-side password encryption. On failure check Job events and role
state before continuing. If interrupted ensure the temporary
`database-setup` Secret and Job are removed from this namespace.
Do not rerun against an existing database or repurpose the local Secret.

```powershell
python infra/benchmark.py bootstrap
if ($LASTEXITCODE) { throw "Check database bootstrap" }
$manifest = Join-Path $dir 'release.yaml'
python infra/benchmark.py render $d.account $d.cluster $tag --output $manifest
if ($LASTEXITCODE) { throw "Render failed" }
kubectl --context $d.cluster -n dwe apply --dry-run=server --validate=strict -f $manifest
if ($LASTEXITCODE) { throw "Manifest rejected" }
kubectl --context $d.cluster -n dwe apply -f $manifest
kubectl --context $d.cluster -n dwe wait deploy --all --for=condition=Available --timeout=180s
kubectl --context $d.cluster -n dwe get pods -o wide
kubectl --context $d.cluster get nodes -o custom-columns=NODE:.metadata.name,INSTANCE:.spec.providerID
```

The raw cloud overlay has invalid placeholder images. Deploy only the
rendered release. Confirm the coordinator applied migrations, acquired
the advisory lock and restored history. Verify workers cannot access
5432 and that only the intended peer flows work before benchmarking.

### Forward and measure

In **each** extra terminal restore the profile and isolated kubeconfig
from the repository root. Run one forward per terminal on loopback.
Replace the example suffix by the reviewed one.

```powershell
$env:AWS_PROFILE = 'dwe-sandbox'
$env:AWS_REGION = 'us-east-1'
$env:KUBECONFIG = "$PWD\infra\aws\private\artifacts\dwe-bench-demo01.kubeconfig"
kubectl config current-context
kubectl -n dwe port-forward svc/coordinator 18080:8080
kubectl -n dwe port-forward svc/prometheus 19091:9090
kubectl -n dwe port-forward svc/grafana 13000:3000
```

Close any local forwards first. Check [targets](http://127.0.0.1:19091/targets)
and [Grafana](http://127.0.0.1:13000/d/dwe-overview) as admin. Use the
[local clipboard retrieval](../docs/runbook.md#local-kubernetes-in-vs-code)
with the **EKS** kubeconfig, then clear the clipboard. Return to the
main terminal. Confirm the two worker IDs match these pods.

```powershell
Invoke-RestMethod http://127.0.0.1:18080/readyz
(Invoke-RestMethod http://127.0.0.1:18080/workers).workers
kubectl --context $d.cluster -n dwe scale deploy/worker --replicas=2
& ./infra/measure.ps1
kubectl --context $d.cluster -n dwe logs deploy/coordinator --tail=500 | Set-Content "$dir/coordinator.log"
kubectl --context $d.cluster -n dwe logs -l app=worker --prefix --tail=200 | Set-Content "$dir/workers.log"
kubectl --context $d.cluster -n dwe get events | Set-Content "$dir/events.txt"
Invoke-RestMethod 'http://127.0.0.1:19091/api/v1/targets' | ConvertTo-Json -Depth 12 | Set-Content "$dir/targets.json"
```

[measure.ps1](measure.ps1) repeats the local 32 independent 250 ms tasks
three times each at 1/2/4/8 replicas. It matches task worker IDs to pod
names, then node names and EC2 provider IDs. At two or more replicas it
rejects runs using only one instance, retries or unmapped pods. Review
per-task CSVs and runs.csv. Use median run duration, tasks/s and nearest
rank scheduling P50/P95. Record instance CPU credit balance, DB load,
configuration, time window and billed costs separately. Workload timing
excludes final commit acknowledgment. Keep logs and CSVs private. Compare
with [kind results](../docs/benchmarks.md#milestone-8--single-node-kubernetes).
This is a plan for future measurements. No EC2 throughput has been measured.

## Teardown after the approved experiment

### Emergency restart from a new terminal

Budget four hours maximum from the start of provisioning, including
cleanup. Set an independent alarm at three hours and begin teardown then,
or earlier if blocked. Costs continue until AWS removes resources. If
interrupted, do not start another apply. From the original repository
root resume the same authorized cleanup using the same account and state.

```powershell
$env:AWS_PROFILE = 'dwe-sandbox'
$env:AWS_REGION = 'us-east-1'
if (!(Test-Path infra/aws/private/terraform.tfstate)) { throw "Locate original state before continuing" }
if ((terraform -chdir=infra/aws workspace show) -ne 'default') { throw "Wrong workspace" }
aws sts get-caller-identity
terraform -chdir=infra/aws state list
$d = terraform -chdir=infra/aws output -json deployment | ConvertFrom-Json
$dir = Join-Path (Get-Location) 'infra/aws/private/artifacts'
$env:KUBECONFIG = Join-Path $dir "$($d.cluster).kubeconfig"
$tag = Get-Content "$dir/release-tag.txt" -ErrorAction Stop
if ($tag -notmatch '^[a-f0-9]{40}$') { throw "Verify the original release tag" }
```

If provisioning stopped before outputs, kubeconfig or tag were created,
compare the caller and resource inventory against the original private
inputs and Terraform state. Only skip Kubernetes or image cleanup after
confirming those stages never created anything. In that case start at
the destroy-plan command below. Never force-unlock a running operation.
Check for partially created resources outside the state as well.

### Scoped cleanup

This destroys the benchmark database **without a snapshot**. Drain work,
export any required data, stop forwards and confirm authorization first.
Use the original working directory, isolated profile, kubeconfig, Terraform
state, region, tag and shell variables. If anything failed mid-provision,
inspect `terraform -chdir=infra/aws state list` and the account inventory
first. Do not apply a saved teardown from a different session or project.
If ECR contains unexpected images, investigate rather than forcing deletion.

```powershell
$caller = aws sts get-caller-identity --query Account --output text
$live = aws eks describe-cluster --name $d.cluster --region us-east-1 --output json | ConvertFrom-Json
$server = kubectl --context $d.cluster config view --minify -o jsonpath='{.clusters[0].cluster.server}'
if (!$caller -or $caller -ne $d.account -or !$server -or $server -ne $live.cluster.endpoint -or $live.cluster.resourcesVpcConfig.vpcId -ne $d.vpc -or $live.cluster.tags.Environment -ne $d.cluster) { throw "Wrong target" }
kubectl --context $d.cluster -n dwe get all
kubectl --context $d.cluster delete namespace dwe --wait=true
if ($LASTEXITCODE) { throw "Check namespace cleanup" }
foreach ($svc in 'coordinator','worker') {
    $repo = "$($d.cluster)/$svc"
    aws ecr list-images --repository-name $repo --region us-east-1
    aws ecr batch-delete-image --repository-name $repo --region us-east-1 --image-ids "imageTag=$tag"
    aws ecr list-images --repository-name $repo --region us-east-1
}
terraform -chdir=infra/aws plan -destroy -input=false -var-file=private/benchmark.tfvars -out=private/remove.tfplan
if ($LASTEXITCODE) { throw "Destroy plan failed" }
terraform -chdir=infra/aws show private/remove.tfplan
```

Check both repositories are empty and every planned deletion belongs to
this run. Stop on drift, access errors, stale credentials or unexpected
identifiers. Only after confirming the exact destruction plan:

```powershell
terraform -chdir=infra/aws apply private/remove.tfplan
if ($LASTEXITCODE) { throw "Destruction incomplete" }
terraform -chdir=infra/aws state list
aws resourcegroupstaggingapi get-resources --region us-east-1 --tag-filters "Key=Environment,Values=$($d.cluster)"
aws ec2 describe-instances --region us-east-1 --filters "Name=vpc-id,Values=$($d.vpc)" --query 'Reservations[].Instances[].[InstanceId,State.Name]'
aws ec2 describe-volumes --region us-east-1 --filters "Name=tag:Environment,Values=$($d.cluster)" --query 'Volumes[].VolumeId'
aws rds describe-db-snapshots --region us-east-1 --db-instance-identifier $d.cluster --query 'DBSnapshots[].DBSnapshotIdentifier'
aws eks describe-cluster --region us-east-1 --name $d.cluster
aws rds describe-db-instances --region us-east-1 --db-instance-identifier $d.cluster
aws secretsmanager describe-secret --region us-east-1 --secret-id $d.master_secret_arn
aws ecr describe-repositories --region us-east-1 --repository-names "$($d.cluster)/worker" "$($d.cluster)/coordinator"
```

Expect empty state and no live inventory. For deleted identifiers expect
resource-not-found responses. Access denied is inconclusive. Check the
sandbox console for surviving Auto Scaling groups, ENIs, IPs, volumes,
snapshots, automated backups, images, secrets and unexpected load balancers
or NAT. Recheck Bills/Cost Explorer after billing catches up. Tag queries
alone miss untagged resources. Retain protected state until cleanup is
confirmed, then remove local plan files and kubeconfig per retention policy.
