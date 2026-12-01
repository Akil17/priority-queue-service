"""HTTP consumer: python -m stubs.consumer [--url ...] [--queue jobs] [--workers 4] [--crash 0.1] [--idle-exit 3] [--dead-letters]

Each worker long-polls, "processes" the message, and acks with its receipt. With --crash, a
share of deliveries is dropped without an ack, to show redelivery after the visibility timeout.
With --dead-letters, it consumes the queue's dead-letter line instead, under the same rules.
Exits after --idle-exit seconds with nothing to do.
"""

from __future__ import annotations

import argparse
import collections
import random
import threading
import time

from .http_client import Client


def main() -> None:
    parser = argparse.ArgumentParser(description="Consume and ack messages")
    parser.add_argument("--url", default="http://127.0.0.1:8080")
    parser.add_argument("--queue", default="jobs")
    parser.add_argument("--workers", type=int, default=4)
    parser.add_argument("--crash", type=float, default=0.0, help="share of deliveries dropped without ack")
    parser.add_argument("--work-ms", type=float, default=1.0, help="pretend processing time")
    parser.add_argument("--idle-exit", type=float, default=3.0)
    parser.add_argument("--dead-letters", action="store_true", help="consume the dead-letter line instead of the main queue")
    args = parser.parse_args()
    line = "dead-letters" if args.dead_letters else "messages"  # where the ack goes
    dequeue_path = f"/queues/{args.queue}/dead-letters/dequeue" if args.dead_letters else f"/queues/{args.queue}/dequeue"

    client = Client(args.url)
    lock = threading.Lock()
    stats: collections.Counter[str] = collections.Counter()

    def work(k: int) -> None:
        rng = random.Random(k)
        idle_since = time.monotonic()
        while time.monotonic() - idle_since < args.idle_exit:
            status, d = client.call("POST", dequeue_path, {"wait_seconds": 1})
            if status == 204:
                continue
            if status != 200:
                raise RuntimeError(f"dequeue failed: {status} {d}")
            idle_since = time.monotonic()
            time.sleep(args.work_ms / 1000)
            if rng.random() < args.crash:
                with lock:
                    stats["crashed"] += 1
                continue
            status, resp = client.call("POST", f"/queues/{args.queue}/{line}/{d['message_id']}/ack", {"receipt": d["receipt"]})
            with lock:
                if status == 200:
                    stats["acked"] += 1
                    stats[f"acked {d['priority']}"] += 1
                else:  # e.g. 409 LeaseExpired: this worker was slower than the visibility timeout
                    stats[f"ack refused ({resp and resp.get('error')})"] += 1

    threads = [threading.Thread(target=work, args=(k,)) for k in range(args.workers)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    print(dict(stats))
    status, m = client.call("GET", f"/queues/{args.queue}/metrics")
    keys = ("ready", "in_flight", "acked_total", "redelivered_total", "dead_lettered_total", "dead_letters", "dead_letters_consumed_total")
    print({k: m[k] for k in keys})


if __name__ == "__main__":
    main()
