"""Public types: priorities, queue settings, what a consumer receives, and errors."""

from __future__ import annotations

import enum
import math
import re
from dataclasses import dataclass, field

# ----- limits and name rule -----

QUEUE_NAME_RE = re.compile(r"^[A-Za-z0-9_.-]{1,80}$")
MAX_WAIT_SECONDS = 20.0  # longest a dequeue may block (long poll), like SQS
MAX_PAYLOAD_BYTES = 256 * 1024  # highest max_payload_bytes a queue may set; the HTTP request-size cap is sized for it


# ----- data shapes: priority and state -----

class Priority(enum.IntEnum):
    """Lower value is served first."""

    HIGH = 0
    MEDIUM = 1
    LOW = 2

    @classmethod
    def parse(cls, value: object) -> Priority:
        if isinstance(value, Priority):
            return value
        if isinstance(value, str):
            try:
                return cls[value.strip().upper()]
            except KeyError:
                pass
        raise InvalidArgument(f"priority must be one of {[p.name for p in cls]}, got {value!r}")


class State(enum.Enum):
    """Where a stored message is in its line: the main queue's, or the dead-letter line. Acked, expired, consumed and dropped messages are deleted, so they have no state."""

    READY = "ready"
    IN_FLIGHT = "in_flight"


# ----- config and its checks -----

@dataclass(frozen=True)
class QueueConfig:
    """The settings of one queue. Frozen: configure() replaces it whole, and __post_init__ checks every value."""

    visibility_timeout: float = 30.0  # seconds a dequeued message stays hidden
    max_redeliveries: int = 5  # returns to the line after a failure; one more failure -> dead-letter
    max_payload_bytes: int = MAX_PAYLOAD_BYTES  # at most MAX_PAYLOAD_BYTES
    max_dead_letters: int = 10_000  # letters waiting in the dead-letter line, past which the oldest waiting one is dropped (and counted); also the most letters workers may hold at once
    max_messages: int = 1_000_000  # ready + in flight; enqueue is refused (QueueFull) at this many
    max_bytes: int = 1024**3  # payload bytes of ready + in flight; enqueue is refused (QueueFull) past this

    def __post_init__(self) -> None:
        if not _is_positive_number(self.visibility_timeout):
            raise InvalidArgument("visibility_timeout must be a positive number of seconds")
        for name in ("max_redeliveries", "max_payload_bytes", "max_dead_letters", "max_messages", "max_bytes"):
            value = getattr(self, name)
            if not isinstance(value, int) or isinstance(value, bool) or value < 0:
                raise InvalidArgument(f"{name} must be a non-negative integer")
        if self.max_payload_bytes == 0 or self.max_dead_letters == 0 or self.max_messages == 0 or self.max_bytes == 0:
            raise InvalidArgument("max_payload_bytes, max_dead_letters, max_messages and max_bytes must be at least 1")
        if self.max_payload_bytes > MAX_PAYLOAD_BYTES:
            raise InvalidArgument(f"max_payload_bytes must be at most {MAX_PAYLOAD_BYTES}")


# ----- data shapes: what a consumer receives -----

@dataclass(frozen=True)
class Delivery:
    """What a consumer gets from dequeue."""

    message_id: str
    payload: bytes | str
    priority: Priority
    receipt: str  # identifies this delivery; ack and nack require it, so a late ack from an earlier delivery is refused
    attempt: int  # 1 on the first delivery, 2 on the first redelivery, ...


@dataclass(frozen=True)
class DeadLetter:
    """A message that used up its redeliveries, as dead_letters() shows it."""

    message_id: str
    payload: bytes | str
    priority: Priority
    attempts: int  # deliveries in the main queue, frozen when it was dead-lettered
    reason: str  # "timeout" or "nack": what caused the last failure


@dataclass(frozen=True)
class DeadLetterDelivery(DeadLetter):
    """What a worker gets from dequeue_dead_letter: the dead letter, and the receipt its ack or nack must carry."""

    receipt: str


# ----- data shapes: the metrics snapshot -----

@dataclass(frozen=True)
class HistogramSnapshot:
    """Counts as in a Prometheus histogram: cumulative_counts[i] observations were <= bounds[i]."""

    bounds: tuple[float, ...]  # upper bounds, ascending
    cumulative_counts: tuple[int, ...]  # one per bound, then a last one for +Inf, equal to count
    sum: float
    count: int


@dataclass(frozen=True)
class QueueMetrics:
    """A snapshot of one queue: counts now, totals since it started, rates and wait times."""

    queue: str
    ready: dict[str, int]  # by priority name
    in_flight: int
    stored_bytes: int  # payload bytes of ready and in-flight messages; dead letters are not counted
    dead_letters: int  # currently in the dead-letter store: waiting in its line or held by a worker
    dead_letters_in_flight: int  # the held part of dead_letters
    oldest_ready_age_seconds: float  # 0.0 when nothing is ready
    enqueued_total: dict[str, int]
    acked_total: dict[str, int]
    redelivered_total: dict[str, int]  # by reason: timeout, nack
    dead_lettered_total: int
    dead_letters_dropped_total: int
    dead_letters_consumed_total: int  # acked from the dead-letter line
    expired_total: int
    rejected_total: int  # enqueues refused because the queue was full
    enqueue_rate_per_second: float  # over the last 60 seconds
    ack_rate_per_second: float
    wait_seconds: dict[str, HistogramSnapshot]  # enqueue to first delivery, by priority name
    config: QueueConfig = field(repr=False, default_factory=QueueConfig)


# ----- errors -----

class QueueError(Exception):
    """Base class for every error this service raises on purpose."""


class InvalidArgument(QueueError, ValueError):
    """A value from the caller is not acceptable: wrong type or range, a bad name, or an unknown setting."""

    pass


class PayloadTooLarge(InvalidArgument):
    """The payload is larger than the queue's max_payload_bytes."""

    pass


class QueueFull(QueueError):
    """The queue holds max_messages (ready + in flight) or max_bytes of payload; room frees when a message is acked, expires or is dead-lettered."""


class TooManyQueues(QueueError):
    """The service already holds its maximum number of queues."""


class QueueNotFound(QueueError, LookupError):
    """No queue has this name."""

    pass


class QueueAlreadyExists(QueueError):
    """A queue with this name already exists."""

    pass


class MessageNotFound(QueueError, LookupError):
    """Unknown id, or the message was already acked or expired."""


class LeaseExpired(QueueError):
    """The caller's hold on the message ran out: it is back in line or dead-lettered."""


class StaleReceipt(LeaseExpired):
    """The receipt belongs to an earlier delivery; the message was redelivered since."""


# ----- config checks (helper) -----

def _is_positive_number(value: object) -> bool:
    if not isinstance(value, (int, float)) or isinstance(value, bool):
        return False
    try:
        return math.isfinite(value) and value > 0
    except OverflowError:  # an int too big to turn into a float is not a usable number either
        return False
