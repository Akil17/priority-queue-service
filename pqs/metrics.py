"""Throughput windows and Prometheus text output."""

from __future__ import annotations

from collections.abc import Iterable

from .models import QueueMetrics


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


_METRICS = [
    # name, type, help
    ("pq_messages_ready", "gauge", "Messages waiting to be dequeued, by priority."),
    ("pq_messages_in_flight", "gauge", "Messages dequeued and not yet acked or timed out."),
    ("pq_dead_letter_messages", "gauge", "Messages currently held in the dead-letter store."),
    ("pq_oldest_message_age_seconds", "gauge", "Age of the oldest ready (not in flight, not expired) message."),
    ("pq_enqueued_total", "counter", "Messages enqueued. Throughput: rate(pq_enqueued_total[1m])."),
    ("pq_enqueue_rejected_total", "counter", "Enqueues refused because the queue was full."),
    ("pq_acked_total", "counter", "Messages acknowledged. Throughput: rate(pq_acked_total[1m])."),
    ("pq_redelivered_total", "counter", "Messages returned to the line after a failure, by reason."),
    ("pq_dead_lettered_total", "counter", "Messages moved to the dead-letter store."),
    ("pq_dead_letters_dropped_total", "counter", "Dead letters dropped because the store was full."),
    ("pq_expired_total", "counter", "Messages deleted because their TTL passed before an ack."),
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
        samples["pq_dead_letter_messages"].append(f'{{queue="{q}"}} {m.dead_letters}')
        samples["pq_oldest_message_age_seconds"].append(f'{{queue="{q}"}} {m.oldest_ready_age_seconds:.3f}')
        for priority, count in m.enqueued_total.items():
            samples["pq_enqueued_total"].append(f'{{queue="{q}",priority="{priority}"}} {count}')
        samples["pq_enqueue_rejected_total"].append(f'{{queue="{q}"}} {m.rejected_total}')
        for priority, count in m.acked_total.items():
            samples["pq_acked_total"].append(f'{{queue="{q}",priority="{priority}"}} {count}')
        for reason, count in m.redelivered_total.items():
            samples["pq_redelivered_total"].append(f'{{queue="{q}",reason="{reason}"}} {count}')
        samples["pq_dead_lettered_total"].append(f'{{queue="{q}"}} {m.dead_lettered_total}')
        samples["pq_dead_letters_dropped_total"].append(f'{{queue="{q}"}} {m.dead_letters_dropped_total}')
        samples["pq_expired_total"].append(f'{{queue="{q}"}} {m.expired_total}')

    lines: list[str] = []
    for name, kind, help_text in _METRICS:
        lines.append(f"# HELP {name} {help_text}")
        lines.append(f"# TYPE {name} {kind}")
        lines.extend(f"{name}{sample}" for sample in samples[name])
    return "\n".join(lines) + "\n"


def _escape(label_value: str) -> str:
    return label_value.replace("\\", "\\\\").replace('"', '\\"').replace("\n", "\\n")
