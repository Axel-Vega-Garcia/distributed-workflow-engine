"""Render offline or bootstrap a fresh, explicitly selected benchmark namespace."""
import argparse
import json
from pathlib import Path
import re
import secrets
import subprocess
import sys
from urllib.request import urlopen

ROOT = Path(__file__).resolve().parent
CA = "https://truststore.pki.rds.amazonaws.com/us-east-1/us-east-1-bundle.pem"


def run(*args, payload=None):
    return subprocess.check_output(args, cwd=ROOT, input=payload, encoding="utf-8")


def render(account, cluster, tag):
    if not (re.fullmatch(r"[0-9]{12}", account)
            and re.fullmatch(r"dwe-bench-[a-z][a-z0-9]{2,11}", cluster)
            and re.fullmatch(r"[a-f0-9]{7,64}", tag)):
        raise ValueError("Expected account ID, benchmark name and Git revision")
    manifest = run("kubectl", "kustomize", "k8s")
    registry = f"{account}.dkr.ecr.us-east-1.amazonaws.com/{cluster}"
    for service in ("coordinator", "worker"):
        old = f"ecr.invalid/{service}:pending"
        if manifest.count(old) != 1:
            raise ValueError(f"Missing unique {service} image placeholder")
        manifest = manifest.replace(old, f"{registry}/{service}:{tag}")
    if any(item in manifest for item in ("kind: StatefulSet", "sslmode=disable", "ecr.invalid")):
        raise ValueError("Unexpected local configuration")
    return manifest


def bootstrap():
    deployment = json.loads(run("terraform", "-chdir=aws", "output", "-json", "deployment"))
    name = deployment["cluster"]
    if not re.fullmatch(r"dwe-bench-[a-z][a-z0-9]{2,11}", name):
        raise ValueError("Unexpected cluster name")
    aws = ["aws", "--region", "us-east-1", "--output", "json", "--no-cli-pager"]
    identity = json.loads(run(*aws, "sts", "get-caller-identity"))
    cluster = json.loads(run(*aws, "eks", "describe-cluster", "--name", name))["cluster"]
    kube = ["kubectl", "--context", name, "-n", "dwe"]
    server = run(*kube, "config", "view", "--minify", "-o", "jsonpath={.clusters[0].cluster.server}")
    if (identity["Account"] != deployment["account"] or server != cluster["endpoint"]
            or cluster["resourcesVpcConfig"]["vpcId"] != deployment["vpc"]
            or cluster.get("tags", {}).get("Environment") != name):
        raise ValueError("Account, VPC, project tag or Kubernetes endpoint mismatch")

    def create(kind, resource, **data):
        # Only stdin carries credentials. Avoid last-applied annotations.
        doc = {"apiVersion": "v1", "kind": kind, "metadata": {"name": resource},
               "stringData" if kind == "Secret" else "data": data}
        run(*kube, "create", "-f", "-", payload=json.dumps(doc))

    # Refuse an existing namespace. Never overwrite another deployment.
    with urlopen(CA, timeout=20) as response:
        bundle = response.read().decode("ascii")
    run(*kube, "create", "namespace", "dwe")
    run(*kube, "apply", "-f", "k8s/policy.yaml")
    create("ConfigMap", "rds-ca", **{"bundle.pem": bundle})
    create("Secret", "grafana", password=secrets.token_hex(24))
    password = secrets.token_hex(32)
    host = deployment["host"]
    create("Secret", "database", url=f"postgres://dwe_app:{password}@{host}/workflow"
           "?sslmode=verify-full&sslrootcert=/rds/bundle.pem")
    response = json.loads(run(*aws, "secretsmanager", "get-secret-value",
                              "--secret-id", deployment["master_secret_arn"]))
    master = json.loads(response["SecretString"])
    create("Secret", "database-setup", PGHOST=host, PGPASSWORD=master["password"],
           APP_PASSWORD=password)
    try:
        run(*kube, "create", "-f", "bootstrap.yaml")
        run(*kube, "wait", "--for=condition=complete", "job/database-setup", "--timeout=210s")
    finally:
        run(*kube, "delete", "secret", "database-setup", "--ignore-not-found")
        run(*kube, "delete", "-f", "bootstrap.yaml", "--ignore-not-found")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    actions = parser.add_subparsers(dest="action", required=True)
    output = actions.add_parser("render")
    output.add_argument("--output", type=Path)
    for field in ("account", "cluster", "tag"):
        output.add_argument(field)
    actions.add_parser("bootstrap")
    args = parser.parse_args()
    if args.action == "render":
        release = render(args.account, args.cluster, args.tag).encode()
        if args.output:
            args.output.write_bytes(release)
        else:
            sys.stdout.buffer.write(release)
    else:
        bootstrap()
