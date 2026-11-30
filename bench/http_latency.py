"""Measure latency of each HTTP call with producers and consumers on a real server in another process.

    python3 -m bench.http_latency

Each thread keeps one connection open for all its calls, as a real client does, so the numbers
measure the service and not connection setup. Numbers depend on the machine and Python version.
"""

from __future__ import annotations

import http.client
import json
import math
import platform
import re
import subprocess
import sys
import threading
import time
from pathlib import Path
from urllib.parse import urlsplit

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


def connect(url: str) -> http.client.HTTPConnection:
    return http.client.HTTPConnection(urlsplit(url).netloc, timeout=30)


def call(conn: http.client.HTTPConnection, method: str, path: str, body: dict | None = None) -> tuple[int, dict | None]:
    """One request on a kept-alive connection. If the server closed it, reconnect once and retry."""
    for attempt in (1, 2):
        try:
            conn.request(method, path, None if body is None else json.dumps(body), {"Content-Type": "application/json"})
            resp = conn.getresponse()
            text = resp.read()
            return resp.status, (json.loads(text) if text else None)
        except (http.client.HTTPException, OSError):
            conn.close()  # the next request opens a new connection
            if attempt == 2:
                raise


def percentile(sorted_ms: list[float], p: float) -> float:
    return sorted_ms[max(math.ceil(p / 100 * len(sorted_ms)) - 1, 0)]


def main() -> None:
    server, url = start_server()
    try:
        call(connect(url), "POST", "/queues", {"name": "bench"})
        times: dict[str, list[float]] = {"enqueue": [], "dequeue": [], "ack": []}  # seconds per call
        sent: list[str] = []
        acked: list[str] = []  # list.append is safe across threads, so no lock

        def timed(conn: http.client.HTTPConnection, op: str, *args):
            start = time.perf_counter()
            status, body = call(conn, *args)
            if status != 204:  # an empty long poll is not a delivery, so it is left out
                times[op].append(time.perf_counter() - start)
            return status, body

        def produce(worker: int) -> None:
            conn = connect(url)
            for i in range(TOTAL // PRODUCERS):
                _, body = timed(conn, "enqueue", "POST", "/queues/bench/messages", {"payload": f"{worker}-{i}", "priority": PRIORITIES[i % 3]})
                sent.append(body["message_id"])

        def consume() -> None:
            conn = connect(url)
            deadline = time.perf_counter() + TIME_LIMIT
            while len(acked) < TOTAL and time.perf_counter() < deadline:
                status, body = timed(conn, "dequeue", "POST", "/queues/bench/dequeue", {"wait_seconds": 0.05})
                if status == 204:  # nothing yet
                    continue
                timed(conn, "ack", "POST", f"/queues/bench/messages/{body['message_id']}/ack", {"receipt": body["receipt"]})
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
    print(f"{PRODUCERS} producers + {CONSUMERS} consumers, {TOTAL:,} messages, one kept-alive connection per thread, wall time {wall:.2f} s")
    print("dequeue is counted only for calls that returned a message (not the empty 204 polls)")
    for op, seconds in times.items():
        ms = sorted(s * 1000 for s in seconds)
        stats = "  ".join(f"{name} {value:7.2f}" for name, value in [("p50", percentile(ms, 50)), ("p95", percentile(ms, 95)), ("p99", percentile(ms, 99)), ("max", ms[-1])])
        print(f"{op:8} calls {len(ms):5,}  {stats}  (ms)")


if __name__ == "__main__":
    main()
