"""HTTP producer: python -m stubs.producer [--url http://127.0.0.1:8080] [--queue jobs] [--count 1000] [--workers 4]"""

from __future__ import annotations

import argparse
import random
import threading
import time

from .http_client import Client


def main() -> None:
    parser = argparse.ArgumentParser(description="Send messages with random priorities")
    parser.add_argument("--url", default="http://127.0.0.1:8080")
    parser.add_argument("--queue", default="jobs")
    parser.add_argument("--count", type=int, default=1000, help="messages per worker")
    parser.add_argument("--workers", type=int, default=4)
    parser.add_argument("--ttl", type=float, default=None, help="optional TTL in seconds")
    parser.add_argument("--visibility-timeout", type=float, default=30.0, help="used only if this creates the queue")
    args = parser.parse_args()

    client = Client(args.url)
    client.ensure_queue(args.queue, visibility_timeout=args.visibility_timeout)
    sent = [0] * args.workers

    def work(k: int) -> None:
        rng = random.Random(k)
        for i in range(args.count):
            body = {"payload": f"worker{k}-msg{i}", "priority": rng.choice(["HIGH", "MEDIUM", "LOW"])}
            if args.ttl:
                body["ttl_seconds"] = args.ttl
            status, resp = client.call("POST", f"/queues/{args.queue}/messages", body)
            if status != 201:
                raise RuntimeError(f"enqueue failed: {status} {resp}")
            sent[k] += 1

    start = time.monotonic()
    threads = [threading.Thread(target=work, args=(k,)) for k in range(args.workers)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    elapsed = time.monotonic() - start
    print(f"sent {sum(sent)} messages in {elapsed:.1f} s ({sum(sent) / elapsed:.0f}/s)")


if __name__ == "__main__":
    main()
