"""Throughput windows, the wait-time histogram, and Prometheus text output."""

from __future__ import annotations

import bisect
import itertools
from collections.abc import Iterable

from .models import HistogramSnapshot, QueueMetrics

# ----- metrics counters and rates (a queue updates these under its lock) -----

WAIT_BUCKETS = (0.001, 0.005, 0.01, 0.05, 0.1, 0.5, 1, 5, 10, 60, 300)  # seconds; upper bounds for pq_wait_seconds


class RateWindow:
    """Events per second over the last `window` seconds, kept in one-second buckets.

    add() is O(1) and rate() is O(window). Not thread-safe on its own: the owning
    queue calls it under its lock. During the first `window` seconds the rate
    reads low, because empty buckets count as zero.
    """

    def __init__(self, window: int = 60) -> None:
        self._window = window
        self._counts = [0] * window
        self._seconds = [-1] * window  # which second each bucket currently holds

    def add(self, now: float, n: int = 1) -> None:
        second = int(now)
        i = second % self._window
        if self._seconds[i] != second:
            self._seconds[i] = second
            self._counts[i] = 0
        self._counts[i] += n

    def rate(self, now: float) -> float:
        second = int(now)
        oldest = second - self._window
        total = sum(c for c, s in zip(self._counts, self._seconds) if oldest < s <= second)
        return total / self._window


class Histogram:
    """How many observed values fell at or below each bound in WAIT_BUCKETS, plus their sum and count.

    observe() is O(log buckets). Not thread-safe on its own: the owning queue calls it under its lock.
    """

    def __init__(self) -> None:
        self._counts = [0] * (len(WAIT_BUCKETS) + 1)  # one per bound, then one for values above the last
        self._sum = 0.0
        self._count = 0

    def observe(self, value: float) -> None:
        # bisect_left puts a value equal to a bound in that bound's bucket, as Prometheus "le" means <=.
        self._counts[bisect.bisect_left(WAIT_BUCKETS, value)] += 1
        self._sum += value
        self._count += 1

    def snapshot(self) -> HistogramSnapshot:
        return HistogramSnapshot(WAIT_BUCKETS, tuple(itertools.accumulate(self._counts)), self._sum, self._count)


# ----- Prometheus text output -----

_METRICS = [
    # name, type, help
    ("pq_messages_ready", "gauge", "Messages waiting to be dequeued, by priority."),
    ("pq_messages_in_flight", "gauge", "Messages dequeued and not yet acked or timed out."),
    ("pq_stored_bytes", "gauge", "Payload bytes held by ready and in-flight messages."),
    ("pq_dead_letter_messages", "gauge", "Messages currently in the dead-letter store, waiting or taken by a worker."),
    ("pq_dead_letters_in_flight", "gauge", "Dead letters taken by a worker and not yet acked or timed out."),
    ("pq_oldest_message_age_seconds", "gauge", "Age of the oldest ready (not in flight, not expired) message."),
    ("pq_enqueued_total", "counter", "Messages enqueued. Throughput: rate(pq_enqueued_total[1m])."),
    ("pq_enqueue_rejected_total", "counter", "Enqueues refused because the queue was full."),
    ("pq_acked_total", "counter", "Messages acknowledged. Throughput: rate(pq_acked_total[1m])."),
    ("pq_enqueue_rate_per_second", "gauge", "Messages enqueued per second, averaged over the last 60 seconds. Inside Prometheus, rate(pq_enqueued_total[1m]) is more accurate."),
    ("pq_ack_rate_per_second", "gauge", "Messages acknowledged per second, averaged over the last 60 seconds. Inside Prometheus, rate(pq_acked_total[1m]) is more accurate."),
    ("pq_redelivered_total", "counter", "Messages returned to the line after a failure, by reason."),
    ("pq_dead_lettered_total", "counter", "Messages moved to the dead-letter store."),
    ("pq_dead_letters_dropped_total", "counter", "Waiting dead letters dropped because the dead-letter line was full."),
    ("pq_dead_letters_consumed_total", "counter", "Dead letters acked from the dead-letter line."),
    ("pq_expired_total", "counter", "Messages deleted because their TTL passed before an ack."),
    ("pq_wait_seconds", "histogram", "Seconds from enqueue to first delivery, by priority."),
]


def render_prometheus(snapshots: Iterable[QueueMetrics]) -> str:
    """Prometheus text exposition format, version 0.0.4."""
    snapshots = list(snapshots)
    samples: dict[str, list[str]] = {name: [] for name, _, _ in _METRICS}
    for m in snapshots:
        q = _escape(m.queue)
        for priority, count in m.ready.items():
            samples["pq_messages_ready"].append(f'{{queue="{q}",priority="{priority}"}} {count}')
        samples["pq_messages_in_flight"].append(f'{{queue="{q}"}} {m.in_flight}')
        samples["pq_stored_bytes"].append(f'{{queue="{q}"}} {m.stored_bytes}')
        samples["pq_dead_letter_messages"].append(f'{{queue="{q}"}} {m.dead_letters}')
        samples["pq_dead_letters_in_flight"].append(f'{{queue="{q}"}} {m.dead_letters_in_flight}')
        samples["pq_oldest_message_age_seconds"].append(f'{{queue="{q}"}} {m.oldest_ready_age_seconds:.3f}')
        for priority, count in m.enqueued_total.items():
            samples["pq_enqueued_total"].append(f'{{queue="{q}",priority="{priority}"}} {count}')
        samples["pq_enqueue_rejected_total"].append(f'{{queue="{q}"}} {m.rejected_total}')
        for priority, count in m.acked_total.items():
            samples["pq_acked_total"].append(f'{{queue="{q}",priority="{priority}"}} {count}')
        samples["pq_enqueue_rate_per_second"].append(f'{{queue="{q}"}} {m.enqueue_rate_per_second}')
        samples["pq_ack_rate_per_second"].append(f'{{queue="{q}"}} {m.ack_rate_per_second}')
        for reason, count in m.redelivered_total.items():
            samples["pq_redelivered_total"].append(f'{{queue="{q}",reason="{reason}"}} {count}')
        samples["pq_dead_lettered_total"].append(f'{{queue="{q}"}} {m.dead_lettered_total}')
        samples["pq_dead_letters_dropped_total"].append(f'{{queue="{q}"}} {m.dead_letters_dropped_total}')
        samples["pq_dead_letters_consumed_total"].append(f'{{queue="{q}"}} {m.dead_letters_consumed_total}')
        samples["pq_expired_total"].append(f'{{queue="{q}"}} {m.expired_total}')
        for priority, h in m.wait_seconds.items():
            # A histogram's samples are named <name>_bucket, <name>_sum and <name>_count, so these start with the suffix.
            labels = f'queue="{q}",priority="{priority}"'
            for bound, count in zip([*h.bounds, "+Inf"], h.cumulative_counts):
                samples["pq_wait_seconds"].append(f'_bucket{{{labels},le="{bound}"}} {count}')
            samples["pq_wait_seconds"].append(f"_sum{{{labels}}} {h.sum}")
            samples["pq_wait_seconds"].append(f"_count{{{labels}}} {h.count}")

    lines: list[str] = []
    for name, kind, help_text in _METRICS:
        lines.append(f"# HELP {name} {help_text}")
        lines.append(f"# TYPE {name} {kind}")
        lines.extend(f"{name}{sample}" for sample in samples[name])
    return "\n".join(lines) + "\n"


def _escape(label_value: str) -> str:
    return label_value.replace("\\", "\\\\").replace('"', '\\"').replace("\n", "\\n")
