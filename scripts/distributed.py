"""Loopback integration demo and benchmark. Run from the repository root."""
import argparse
import datetime
import http.client
import json
import math
import os
import pathlib
import socket
import statistics
import subprocess
import tempfile
import time
from contextlib import contextmanager


def request(method, path, body=None):
    conn = http.client.HTTPConnection("127.0.0.1", 8080, timeout=5)
    try:
        conn.request(method, path, json.dumps(body) if body is not None else None,
                     {"Content-Type": "application/json"})
        res = conn.getresponse()
        data = res.read()
        if res.status not in (200, 202):
            raise RuntimeError((res.status, data))
        return json.loads(data)
    finally:
        conn.close()


def until(read, predicate, interval=0.01):
    deadline = time.monotonic() + 30
    while time.monotonic() < deadline:
        data = read()
        if predicate(data):
            return data
        time.sleep(interval)
    raise TimeoutError(data)


@contextmanager
def cluster(folder, count, capacity):
    processes = []

    def spawn(name, *args):
        proc = subprocess.Popen([str(folder / (name + ".exe")), *map(str, args)],
                                stderr=subprocess.DEVNULL,
                                creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0))
        processes.append(proc)
        return proc

    # Refuse to send work to an existing coordinator.
    for port in ([8080, 9090] if count else [8080]):
        with socket.socket() as check:
            check.bind(("127.0.0.1", port))
    try:
        server = spawn("coordinator", "-mode", "distributed" if count else "local",
                       "-workers", max(1, count) * capacity, "-max-workflows", 1)
        for _ in range(300):
            if server.poll() is not None:
                raise RuntimeError("coordinator exited during startup")
            try:
                request("GET", "/workflows")
                break
            except OSError:
                time.sleep(0.02)
        else:
            raise TimeoutError("coordinator startup")
        workers = {}
        for i in range(count):
            name = "w" + str(i + 1)
            workers[name] = spawn("worker", "-id", name, "-capacity", capacity)
        if count:
            until(lambda: request("GET", "/workers")["workers"],
                  lambda rows: {r["id"] for r in rows} == set(workers))
        yield workers
    finally:
        for proc in reversed(processes):
            if proc.poll() is None:
                proc.terminate()
            proc.wait(timeout=5)


def submit(definition):
    return "/workflows/" + request("POST", "/workflows", definition)["id"]


def finished(path):
    return until(lambda: request("GET", path),
                 lambda r: r["status"] not in ("pending", "running"), 0.001)


def demo(folder):
    with cluster(folder, 2, 2) as workers:
        print("worker PIDs", {k: v.pid for k, v in workers.items()})
        definition = json.loads(pathlib.Path("examples/parallel.json").read_text())
        path = submit(definition)
        busy = until(lambda: request("GET", "/workers")["workers"],
                     lambda rows: all(len(w["assignments"]) == 2 for w in rows))
        print("active", [(w["id"], len(w["assignments"])) for w in busy])
        run = finished(path)
        print(run["status"], [(t["task_id"], t["worker_id"]) for t in run["tasks"]])
        if run["status"] != "succeeded":
            raise RuntimeError(run)
        path = submit(definition)
        until(lambda: request("GET", path),
              lambda r: sum(t["status"] == "running" for t in r["tasks"]) == 4)
        workers["w1"].kill()
        run = finished(path)
        print("after disconnect", run["status"],
              [(t["task_id"], t["status"]) for t in run["tasks"]])
        if run["status"] != "failed" or not any(t["status"] == "lost" for t in run["tasks"]):
            raise RuntimeError(run)


def elapsed_ms(start, finish):
    def parse(value):
        return datetime.datetime.fromisoformat(value.replace("Z", "+00:00"))
    return (parse(finish) - parse(start)).total_seconds() * 1000


def measure(kind, size, repetitions):
    tasks = [{"id": str(i), "type": kind, "duration_ms": 20 if kind == "work" else 0}
             for i in range(size)]
    definition = {"id": "benchmark", "tasks": tasks}
    wall, server, latency = [], [], []
    for i in range(repetitions + 1):
        start = time.perf_counter()
        run = finished(submit(definition))
        duration = (time.perf_counter() - start) * 1000
        if run["status"] != "succeeded" or len(run["tasks"]) != size:
            raise RuntimeError(run)
        if i == 0:
            continue
        wall.append(duration)
        server.append(elapsed_ms(run["started_at"], run["finished_at"]))
        latency.extend(elapsed_ms(t["ready_at"], t["started_at"]) for t in run["tasks"])
    latency.sort()
    median = statistics.median(wall)
    return dict(wall=round(median, 4), server=round(statistics.median(server), 4),
                rate=round(size * 1000 / median, 2),
                p50=latency[math.ceil(len(latency) * 0.50)-1],
                p95=latency[math.ceil(len(latency) * 0.95)-1],
                samples=[round(v, 4) for v in wall])


def benchmark(folder, repetitions):
    for count, capacity in ([(0, n) for n in (1, 2, 4, 8)] +
                            [(n, 1) for n in (1, 2, 4, 8)] + [(1, 8)]):
        with cluster(folder, count, capacity):
            for kind, size in [("noop", 64), ("work", 16)]:
                result = measure(kind, size, repetitions)
                print(json.dumps(dict(workers=count, capacity=capacity, kind=kind, **result)),
                      flush=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--demo", action="store_true", help="kill one of two demo workers")
    parser.add_argument("--repetitions", type=int, default=5)
    args = parser.parse_args()
    if args.repetitions < 1:
        parser.error("repetitions must be positive")
    with tempfile.TemporaryDirectory() as tmp:
        folder = pathlib.Path(tmp)
        for binary in ("coordinator", "worker"):
            subprocess.run(["go", "build", "-o", str(folder / (binary + ".exe")),
                            "./cmd/" + binary], check=True)
        if args.demo:
            demo(folder)
        else:
            benchmark(folder, args.repetitions)
