"""Measure latency of each HTTP call with producers and consumers on a real server in another process.

    python3 -m bench.http_latency

The client opens a new connection for every call (stubs/http_client.py). Numbers depend on the
machine and Python version.
"""

from __future__ import annotations

import math
import platform
import re
import subprocess
import sys
import threading
import time
from pathlib import Path

from stubs.http_client import Client

PRODUCERS = CONSUMERS = 8
TOTAL = 4_000
PRIORITIES = ["LOW", "MEDIUM", "HIGH"]
TIME_LIMIT = 120.0  # seconds; consumers give up after this so a lost message cannot hang the run


def start_server() -> tuple[subprocess.Popen, str]:
    """Run the real server on a free port and read its URL from the line it prints."""
    root = Path(__file__).resolve().parent.parent
    proc = subprocess.Popen([sys.executable, "-m", "pqs", "--port", "0"], stdout=subprocess.PIPE, text=True, cwd=root)
    match = re.search(r"http://\S+", proc.stdout.readline())
    if not match:
        proc.kill()
        sys.exit("could not read the server URL from its first line")
    return proc, match.group()


def percentile(sorted_ms: list[float], p: float) -> float:
    return sorted_ms[max(math.ceil(p / 100 * len(sorted_ms)) - 1, 0)]


def main() -> None:
    server, url = start_server()
    try:
        client = Client(url)
        client.ensure_queue("bench")
        times: dict[str, list[float]] = {"enqueue": [], "dequeue": [], "ack": []}  # seconds per call
        sent: list[str] = []
        acked: list[str] = []  # list.append is safe across threads, so no lock

        def timed(op: str, *args):
            start = time.perf_counter()
            status, body = client.call(*args)
            if status != 204:  # an empty long poll is not a delivery, so it is left out
                times[op].append(time.perf_counter() - start)
            return status, body

        def produce(worker: int) -> None:
            for i in range(TOTAL // PRODUCERS):
                _, body = timed("enqueue", "POST", "/queues/bench/messages", {"payload": f"{worker}-{i}", "priority": PRIORITIES[i % 3]})
                sent.append(body["message_id"])

        def consume() -> None:
            deadline = time.perf_counter() + TIME_LIMIT
            while len(acked) < TOTAL and time.perf_counter() < deadline:
                status, body = timed("dequeue", "POST", "/queues/bench/dequeue", {"wait_seconds": 0.05})
                if status == 204:  # nothing yet
                    continue
                timed("ack", "POST", f"/queues/bench/messages/{body['message_id']}/ack", {"receipt": body["receipt"]})
                acked.append(body["message_id"])

        workers = [threading.Thread(target=produce, args=(w,)) for w in range(PRODUCERS)]
        workers += [threading.Thread(target=consume) for _ in range(CONSUMERS)]
        start = time.perf_counter()
        for t in workers:
            t.start()
        for t in workers:
            t.join()
        wall = time.perf_counter() - start
    finally:
        server.terminate()
        server.wait()

    if len(acked) != len(set(acked)) or sorted(acked) != sorted(sent) or len(sent) != TOTAL:
        sys.exit(f"WRONG: sent {len(sent)}, acked {len(acked)}, distinct acked {len(set(acked))}")

    print(f"Python {platform.python_version()} on {platform.machine()}")
    print(f"{PRODUCERS} producers + {CONSUMERS} consumers, {TOTAL:,} messages, new connection per call, wall time {wall:.2f} s")
    print("dequeue is counted only for calls that returned a message (not the empty 204 polls)")
    for op, seconds in times.items():
        ms = sorted(s * 1000 for s in seconds)
        stats = "  ".join(f"{name} {value:7.2f}" for name, value in [("p50", percentile(ms, 50)), ("p95", percentile(ms, 95)), ("p99", percentile(ms, 99)), ("max", ms[-1])])
        print(f"{op:8} calls {len(ms):5,}  {stats}  (ms)")


if __name__ == "__main__":
    main()
