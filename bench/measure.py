"""Measure memory per message, throughput, and the cost of many leases running out at once, for pqs.Queue (no HTTP).

    python3 -m bench.measure

Numbers depend on the machine and Python version; the README quotes one run.
"""

from __future__ import annotations

import os
import platform
import sys
import threading
import time
import tracemalloc

from pqs import Priority, Queue, QueueConfig


def memory_per_message(n: int = 50_000) -> float:
    payloads = [os.urandom(1024) for _ in range(n)]  # made before tracing, counted separately
    q = Queue("mem", QueueConfig(visibility_timeout=60))
    tracemalloc.start()
    for i, p in enumerate(payloads):
        q.enqueue(p, Priority(i % 3))
    used, _ = tracemalloc.get_traced_memory()
    tracemalloc.stop()
    payload_bytes = sys.getsizeof(payloads[0])
    return used / n + payload_bytes


def single_thread(n: int = 100_000) -> float:
    q = Queue("one", QueueConfig(visibility_timeout=60))
    start = time.perf_counter()
    for i in range(n):
        q.enqueue("x", Priority(i % 3))
        d = q.dequeue()
        q.ack(d.message_id, d.receipt)
    return n / (time.perf_counter() - start)


def threads(producers: int = 4, consumers: int = 4, per_producer: int = 10_000, spin: bool = False, limit: float = 60.0) -> tuple[float, int, int]:
    """Messages acked per second with producers and consumers on one queue.

    spin=True makes consumers call dequeue() in a tight loop instead of long-polling.
    """
    q = Queue("many", QueueConfig(visibility_timeout=60))
    total = producers * per_producer
    acked = [0]
    lock = threading.Lock()
    stop = threading.Event()

    def produce() -> None:
        for i in range(per_producer):
            q.enqueue("x", Priority(i % 3))

    def consume() -> None:
        n = 0
        while not stop.is_set():
            d = q.dequeue() if spin else q.dequeue(wait_seconds=0.05)
            if d is not None:
                q.ack(d.message_id, d.receipt)
                n += 1
        with lock:
            acked[0] += n

    workers = [threading.Thread(target=produce) for _ in range(producers)]
    workers += [threading.Thread(target=consume) for _ in range(consumers)]
    start = time.perf_counter()
    for t in workers:
        t.start()
    while time.perf_counter() - start < limit:
        m = q.metrics()
        if sum(m.acked_total.values()) >= total:
            break
        time.sleep(0.01)
    elapsed = time.perf_counter() - start
    stop.set()
    for t in workers:
        t.join()
    return acked[0] / elapsed, acked[0], total


class _Clock:
    """A clock moved by hand, so every lease can run out at the same moment."""

    def __init__(self) -> None:
        self.now = 0.0

    def __call__(self) -> float:
        return self.now


def timeout_burst(n: int = 100_000) -> float:
    """Seconds the next call takes after n leases ran out together: it puts all n back in line first."""
    clock = _Clock()
    q = Queue("burst", QueueConfig(visibility_timeout=30), clock)
    for i in range(n):
        q.enqueue("x", Priority(i % 3))
    for _ in range(n):
        q.dequeue()
    clock.now += 31  # past every lease deadline
    start = time.perf_counter()
    q.metrics()
    return time.perf_counter() - start


def main() -> None:
    print(f"Python {platform.python_version()} on {platform.machine()}")
    print(f"memory per waiting message, 1 KiB payload: {memory_per_message():,.0f} bytes")
    print(f"1 thread, enqueue -> dequeue -> ack:      {single_thread():,.0f} cycles/s")
    rate, done, total = threads()
    print(f"4 producers + 4 long-polling consumers:   {rate:,.0f} msgs/s ({done:,}/{total:,})")
    rate, done, total = threads(per_producer=500, spin=True, limit=30)
    print(f"4 producers + 4 spinning consumers:       {rate:,.0f} msgs/s ({done:,}/{total:,})")
    for n in (100_000, 400_000):
        print(f"{n:,} leases run out together, next call takes: {timeout_burst(n) * 1000:,.0f} ms")


if __name__ == "__main__":
    main()
