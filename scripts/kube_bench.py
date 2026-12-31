"""Local kind only. Scale workers and optionally delete active worker pods."""
import argparse
import json
import math
import statistics
import subprocess
import time
from datetime import datetime
from pathlib import Path
from urllib.request import Request, urlopen


def kube(*args):
    return subprocess.check_output(["kubectl", "--context", "kind-dwe8", "-n", "dwe", *args], text=True)


def api(path, body=None):
    data = json.dumps(body).encode() if body else None
    req = Request("http://127.0.0.1:18080/" + path, data, {"Content-Type": "application/json"})
    with urlopen(req, timeout=5) as response:
        return json.load(response)


def wait(check):
    deadline = time.monotonic() + 100
    while time.monotonic() < deadline:
        result = check()
        if result:
            return result
        time.sleep(.05)
    raise TimeoutError("cluster did not converge")


def scale(n):
    start = time.monotonic()
    kube("scale", "deploy/worker", f"--replicas={n}")
    wait(lambda: len(api("workers")["workers"]) == n)
    print(n, "registered after", round(time.monotonic()-start, 3), "s", flush=True)


def read(run, predicate):
    def check():
        current = api("workflows/" + run["id"])
        if current["status"] in ("failed", "canceled"):
            raise RuntimeError(current["status"])
        return current if predicate(current) else None
    return wait(check)


def stamp(value):
    return datetime.fromisoformat(value.replace("Z", "+00:00"))


def measure(n):
    scale(n)
    body = {"id": "scale", "tasks": [{"id": str(i), "type": "work", "duration_ms": 250}
                                    for i in range(32)]}
    samples = []
    for _ in range(3):
        run = read(api("workflows", body), lambda r: r["status"] == "succeeded")
        elapsed = (stamp(run["finished_at"])-stamp(run["created_at"])).total_seconds()
        delays = sorted((stamp(t["assigned_at"])-stamp(t["ready_at"])).total_seconds()*1000
                        for t in run["tasks"])
        samples.append((elapsed, 32/elapsed, delays[15], delays[math.ceil(.95*32)-1],
                        len({t["worker_id"] for t in run["tasks"]})))
    print("median s, tasks/s, P50/P95 ms, workers used",
          [round(statistics.median(x), 3) for x in zip(*samples)], flush=True)


def failure():
    body = json.loads((Path(__file__).resolve().parents[1] / "examples/recovery.json").read_text())
    active = read(api("workflows", body), lambda r: r["tasks"][1]["status"] == "running")
    worker = active["tasks"][1]["worker_id"]
    if "pod/" + worker not in kube("get", "pods", "-l", "app=worker", "-o", "name").splitlines():
        raise RuntimeError("unexpected worker")
    start = time.monotonic()
    kube("delete", "pod", worker, "--force", "--grace-period=0", "--wait=false")
    wait(lambda: worker not in {w["id"] for w in api("workers")["workers"]})
    detected = time.monotonic()-start
    read(active, lambda r: r["tasks"][1]["attempt"] == 2 and r["tasks"][1]["status"] == "running")
    replaced = time.monotonic()-start
    end = read(active, lambda r: r["status"] == "succeeded")
    assert end["tasks"][0]["assignment_id"] == active["tasks"][0]["assignment_id"]
    assert end["tasks"][1]["worker_id"] != worker
    print("delete to detection, replacement, completion s", detected, replaced,
          time.monotonic()-start, flush=True)
    wait(lambda: len(api("workers")["workers"]) == 2)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--failures", type=int, default=0)
    args = parser.parse_args()
    for count in (1, 2, 4, 8):
        measure(count)
    scale(2)
    for _ in range(args.failures):
        failure()
