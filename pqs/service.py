"""The queue service: a registry of named queues. Each queue has its own lock."""

from __future__ import annotations

import threading
import time

from .metrics import render_prometheus
from .models import (
    QUEUE_NAME_RE,
    DeadLetter,
    DeadLetterDelivery,
    Delivery,
    InvalidArgument,
    Priority,
    QueueAlreadyExists,
    QueueConfig,
    QueueMetrics,
    QueueNotFound,
    TooManyQueues,
)
from .queue import Clock, Queue

# ----- counts and limits -----

MAX_QUEUES = 1000  # each queue costs memory and a set of metric series, and anyone who can reach the API can create them


class QueueService:
    """Owns queues. The registry lock covers only creating and finding queues, never message work."""

    def __init__(self, clock: Clock = time.monotonic) -> None:
        self._clock = clock

        # ----- locking -----
        self._lock = threading.Lock()

        # ----- registry -----
        self._queues: dict[str, Queue] = {}

    # ----- admin -----

    def create_queue(self, name: str, /, **settings: object) -> QueueConfig:
        """Create a queue. settings: visibility_timeout, max_redeliveries, max_payload_bytes, max_dead_letters, max_messages, max_bytes.

        Raises TooManyQueues at MAX_QUEUES queues (a name that already exists still gives QueueAlreadyExists).
        """
        if not isinstance(name, str) or not QUEUE_NAME_RE.match(name):
            raise InvalidArgument("queue name must be 1-80 characters: letters, digits, '_', '-', '.'")
        try:
            config = QueueConfig(**settings)
        except TypeError as exc:  # unknown setting name
            raise InvalidArgument(str(exc)) from None
        with self._lock:
            if name in self._queues:
                raise QueueAlreadyExists(f"queue {name!r} already exists")
            if len(self._queues) >= MAX_QUEUES:
                raise TooManyQueues(f"the service already has {MAX_QUEUES} queues")
            self._queues[name] = Queue(name, config, self._clock)
        return config

    def configure_queue(self, name: str, /, **changes: object) -> QueueConfig:
        return self.queue(name).configure(**changes)

    def queue(self, name: str) -> Queue:
        with self._lock:
            q = self._queues.get(name)
        if q is None:
            raise QueueNotFound(f"no queue named {name!r}")
        return q

    def list_queues(self) -> list[str]:
        with self._lock:
            return sorted(self._queues)

    # ----- messages (each call locks only its own queue) -----

    def enqueue(
        self,
        name: str,
        payload: bytes | str,
        priority: Priority | str = Priority.MEDIUM,
        ttl_seconds: float | None = None,
    ) -> str:
        return self.queue(name).enqueue(payload, priority, ttl_seconds)

    def dequeue(self, name: str, wait_seconds: float = 0.0) -> Delivery | None:
        return self.queue(name).dequeue(wait_seconds)

    def ack(self, name: str, message_id: str, receipt: str) -> None:
        self.queue(name).ack(message_id, receipt)

    def nack(self, name: str, message_id: str, receipt: str) -> str:
        return self.queue(name).nack(message_id, receipt)

    def dead_letters(self, name: str, limit: int = 100) -> list[DeadLetter]:
        return self.queue(name).dead_letters(limit)

    def dequeue_dead_letter(self, name: str, wait_seconds: float = 0.0) -> DeadLetterDelivery | None:
        return self.queue(name).dequeue_dead_letter(wait_seconds)

    def ack_dead_letter(self, name: str, message_id: str, receipt: str) -> None:
        self.queue(name).ack_dead_letter(message_id, receipt)

    def nack_dead_letter(self, name: str, message_id: str, receipt: str) -> str:
        return self.queue(name).nack_dead_letter(message_id, receipt)

    # ----- monitoring -----

    def metrics(self, name: str) -> QueueMetrics:
        return self.queue(name).metrics()

    def all_metrics(self) -> list[QueueMetrics]:
        with self._lock:
            queues = list(self._queues.values())
        return [q.metrics() for q in sorted(queues, key=lambda q: q.name)]

    def prometheus(self) -> str:
        return render_prometheus(self.all_metrics())
