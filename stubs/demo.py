"""In-process demo: producers and unreliable consumers share one queue, then the books are checked.

    python -m stubs.demo [--messages 5000] [--producers 4] [--consumers 8] [--crash 0.15] [--nack 0.05]

Consumers sometimes crash (take a message and never ack) or nack it. Leases are short, so
messages are redelivered while other consumers still work. At the end every message must be
acked or dead-lettered, never both and never neither. Exits 1 if that fails.
"""

from __future__ import annotations

import argparse
import random
import sys
import threading
import time

from pqs import LeaseExpired, Priority, QueueService


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--messages", type=int, default=5000)
    parser.add_argument("--producers", type=int, default=4)
    parser.add_argument("--consumers", type=int, default=8)
    parser.add_argument("--crash", type=float, default=0.15, help="share of deliveries a consumer drops without acking")
    parser.add_argument("--nack", type=float, default=0.05, help="share of deliveries a consumer nacks")
    parser.add_argument("--visibility-timeout", type=float, default=0.1)
    parser.add_argument("--max-redeliveries", type=int, default=3)
    args = parser.parse_args()

    service = QueueService()
    service.create_queue("jobs", visibility_timeout=args.visibility_timeout, max_redeliveries=args.max_redeliveries)
    lock = threading.Lock()
    enqueued: list[str] = []
    acked: list[str] = []
    attempts_by_priority: dict[str, list[int]] = {p.name: [] for p in Priority}
    stop = threading.Event()

    def produce(n: int, seed: int) -> None:
        rng = random.Random(seed)
        mine = []
        for i in range(n):
            priority = rng.choices(list(Priority), weights=[1, 3, 6])[0]
            mine.append(service.enqueue("jobs", f"job-{seed}-{i}", priority))
        with lock:
            enqueued.extend(mine)

    def consume(seed: int) -> None:
        rng = random.Random(1000 + seed)
        while not stop.is_set():
            d = service.dequeue("jobs", wait_seconds=0.2)
            if d is None:
                continue
            roll = rng.random()
            if roll < args.crash:
                continue  # crashed: the lease will run out and the message comes back
            try:
                if roll < args.crash + args.nack:
                    service.nack("jobs", d.message_id, d.receipt)
                else:
                    service.ack("jobs", d.message_id, d.receipt)
                    with lock:
                        acked.append(d.message_id)
                        attempts_by_priority[d.priority.name].append(d.attempt)
            except LeaseExpired:
                pass  # too slow: someone else may hold it now

    start = time.monotonic()
    per = args.messages // args.producers
    total = per * args.producers
    threads = [threading.Thread(target=produce, args=(per, s)) for s in range(args.producers)]
    threads += [threading.Thread(target=consume, args=(s,)) for s in range(args.consumers)]
    for t in threads:
        t.start()

    while True:
        m = service.metrics("jobs")
        settled = sum(m.acked_total.values()) + m.dead_lettered_total
        print(f"\r  ready {sum(m.ready.values()):5d}  in flight {m.in_flight:4d}  acked {sum(m.acked_total.values()):5d}  dead {m.dead_lettered_total:4d}", end="", flush=True)
        if settled == total or time.monotonic() - start > 60:
            break
        time.sleep(0.2)
    stop.set()
    for t in threads:
        t.join(10)
    elapsed = time.monotonic() - start
    print()

    m = service.metrics("jobs")
    dead = {d.message_id for d in service.dead_letters("jobs", limit=total)}
    checks = {
        "every message acked or dead-lettered": dead | set(acked) == set(enqueued),
        "no message both acked and dead-lettered": not (dead & set(acked)),
        "no message acked twice": len(acked) == len(set(acked)),
        "nothing left ready or in flight": sum(m.ready.values()) == 0 and m.in_flight == 0,
    }
    service.queue("jobs").check_invariants()

    print(f"{total} messages, {args.producers} producers, {args.consumers} consumers, {elapsed:.1f} s")
    print(f"  acked {len(acked)}, dead-lettered {len(dead)}, redelivered {m.redelivered_total}")
    for name, values in attempts_by_priority.items():
        if values:
            print(f"  {name:6s}: {len(values):5d} acked, average attempts {sum(values) / len(values):.2f}")
    for name, ok in checks.items():
        print(f"  [{'ok' if ok else 'FAIL'}] {name}")
    print("\nPrometheus sample:")
    print("\n".join(line for line in service.prometheus().splitlines() if line.startswith(("pq_messages_ready", "pq_dead_lettered_total", "pq_redelivered_total"))))
    return 0 if all(checks.values()) else 1


if __name__ == "__main__":
    sys.exit(main())
