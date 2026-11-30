"""One named queue: its data model and every state change, all under one lock.

Message life cycle:

    enqueue -> READY --dequeue--> IN_FLIGHT --ack--> deleted
                 ^                    |
                 |   lease ran out    |  (or nack)
                 +---- or nack -------+--> redeliveries used up --> DEAD (dead-letter store)
                                      +--> TTL passed            --> deleted, counted as expired

Time-based changes (leases running out, TTLs passing) have no background thread.
Every public method first calls _housekeep(now), which applies all changes that are due,
so state is always correct when anyone looks at it, and tests can drive time with a fake clock.
"""

from __future__ import annotations

import collections
import dataclasses
import heapq
import itertools
import math
import threading
import time
import uuid
from collections.abc import Callable
from dataclasses import dataclass

from .metrics import Histogram, RateWindow
from .models import (
    MAX_WAIT_SECONDS,
    DeadLetter,
    Delivery,
    InvalidArgument,
    LeaseExpired,
    MessageNotFound,
    PayloadTooLarge,
    Priority,
    QueueConfig,
    QueueFull,
    QueueMetrics,
    StaleReceipt,
    State,
)

Clock = Callable[[], float]

# Rebuild a heap once it holds this many dead entries and more dead than live ones.
_COMPACT_MIN = 1024


@dataclass(slots=True, eq=False)
class _Message:
    id: str
    payload: bytes | str
    size: int  # payload bytes (UTF-8 for text), counted in Queue._bytes
    priority: Priority
    seq: int  # arrival number; orders messages inside a priority (FIFO)
    enqueued_at: float
    expires_at: float | None
    state: State = State.READY
    deliveries: int = 0  # times handed to a consumer
    redeliveries: int = 0  # times put back in line after a failure
    receipt: str | None = None  # receipt of the current delivery, while IN_FLIGHT


class Queue:
    """A priority queue with leases, retries, a dead-letter store, TTL and metrics.

    Thread-safe: every public method takes self._lock. Different queues never share a lock.
    """

    def __init__(self, name: str, config: QueueConfig | None = None, clock: Clock = time.monotonic) -> None:
        self.name = name
        self._config = config or QueueConfig()
        self._clock = clock
        self._lock = threading.Lock()
        self._wakeup = threading.Condition(self._lock)  # waiting dequeues sleep on this

        self._seq = 0
        self._messages: dict[str, _Message] = {}  # every READY and IN_FLIGHT message
        # One heap per priority of (seq, id). A message that expires while waiting leaves its
        # entry behind ("stale"); entries are checked against _messages when they reach the top.
        self._ready: list[list[tuple[int, str]]] = [[] for _ in Priority]
        self._ready_count = [0] * len(Priority)
        self._stale = [0] * len(Priority)
        # (deadline, seq, delivery number, id). Entries for acked or redelivered messages go stale.
        self._leases: list[tuple[float, int, int, str]] = []
        self._expiry: list[tuple[float, int, str]] = []  # (expires_at, seq, id), TTL messages only
        self._in_flight = 0
        self._bytes = 0  # sum of size over _messages; dead letters are not counted
        self._dead: collections.OrderedDict[str, DeadLetter] = collections.OrderedDict()

        self._enqueued_total = [0] * len(Priority)
        self._acked_total = [0] * len(Priority)
        self._redelivered_total = {"timeout": 0, "nack": 0}
        self._dead_lettered_total = 0
        self._dead_dropped_total = 0
        self._expired_total = 0
        self._rejected_total = 0  # enqueues refused because the queue was full
        self._enqueue_rate = RateWindow()
        self._ack_rate = RateWindow()
        self._wait_time = [Histogram() for _ in Priority]  # enqueue to first delivery

    # ----- admin -----

    @property
    def config(self) -> QueueConfig:
        return self._config

    def configure(self, /, **changes: object) -> QueueConfig:
        """Change settings. New values apply to the next dequeue or failure; current leases keep their deadlines."""
        with self._lock:
            self._housekeep(self._clock())  # failures already due are judged under the old settings
            try:
                new = dataclasses.replace(self._config, **changes)
            except TypeError as exc:  # unknown setting name
                raise InvalidArgument(str(exc)) from None
            self._config = new
            self._trim_dead()
            return new

    # ----- producers -----

    def enqueue(
        self,
        payload: bytes | str,
        priority: Priority | str = Priority.MEDIUM,
        ttl_seconds: float | None = None,
    ) -> str:
        """Add a message and return its id. With ttl_seconds, it is deleted if not acked in time."""
        priority = Priority.parse(priority)
        payload, size = _check_payload(payload)
        if ttl_seconds is not None and not _is_positive(ttl_seconds):
            raise InvalidArgument("ttl_seconds must be a positive number")
        message_id = uuid.uuid4().hex  # made outside the lock: it is a system call
        with self._lock:
            if size > self._config.max_payload_bytes:
                raise PayloadTooLarge(f"payload is {size} bytes; this queue allows {self._config.max_payload_bytes}")
            now = self._clock()
            self._housekeep(now)  # first, so messages that just expired or were dead-lettered no longer count
            if len(self._messages) >= self._config.max_messages:
                self._rejected_total += 1
                raise QueueFull(f"queue is full: it holds {len(self._messages)} messages; this queue allows {self._config.max_messages}")
            if self._bytes + size > self._config.max_bytes:
                self._rejected_total += 1
                raise QueueFull(f"queue is full: it holds {self._bytes} payload bytes and this message adds {size}; this queue allows {self._config.max_bytes} bytes")
            now = self._clock()  # read again: housekeeping can be slow, and the new message's times start after it
            self._seq += 1
            expires_at = None if ttl_seconds is None else now + ttl_seconds
            msg = _Message(message_id, payload, size, priority, self._seq, now, expires_at)
            self._messages[message_id] = msg
            self._bytes += size
            self._push_ready(msg)
            if expires_at is not None:
                heapq.heappush(self._expiry, (expires_at, msg.seq, message_id))
            self._enqueued_total[priority] += 1
            self._enqueue_rate.add(now)
            self._wakeup.notify()
        return message_id

    # ----- consumers -----

    def dequeue(self, wait_seconds: float = 0.0) -> Delivery | None:
        """Take the highest-priority ready message (oldest first within a priority).

        The message is hidden for visibility_timeout seconds; ack it before then or it goes back in line.
        If nothing is ready, wait up to wait_seconds (real time) for a message, then return None.
        """
        if not _is_number(wait_seconds) or not 0 <= wait_seconds <= MAX_WAIT_SECONDS:
            raise InvalidArgument(f"wait_seconds must be between 0 and {MAX_WAIT_SECONDS}")
        receipt = uuid.uuid4().hex  # outside the lock, like message ids
        give_up_at = time.monotonic() + wait_seconds  # waiting uses real time, even under a test clock
        with self._lock:
            while True:
                now = self._clock()
                # Leases that ran out go back in line first, so they compete on priority with everything else.
                self._housekeep(now)
                now = self._clock()  # read again: housekeeping can be slow, and a new lease or sleep starts after it
                msg = self._pop_ready()
                if msg is not None:
                    return self._lease(msg, now, receipt)
                remaining = give_up_at - time.monotonic()
                if remaining <= 0:
                    return None
                next_deadline = self._next_lease_deadline()
                if next_deadline is not None:
                    # Nothing else wakes us when a lease runs out, so sleep no longer than that.
                    remaining = min(remaining, max(next_deadline - now, 0.001))
                self._wakeup.wait(remaining)

    def ack(self, message_id: str, receipt: str) -> None:
        """Delete an in-flight message for good. The receipt is the one the delivery came with.

        Raises InvalidArgument if the receipt is missing or not a string,
        MessageNotFound if the id is unknown, already acked, or expired,
        LeaseExpired if its lease already ran out (it is back in line or dead-lettered),
        StaleReceipt if the receipt is from an earlier delivery.
        """
        _require_receipt(receipt)
        with self._lock:
            now = self._clock()
            self._housekeep(now)
            msg = self._held(message_id, receipt)
            self._remove(msg)
            self._in_flight -= 1
            self._acked_total[msg.priority] += 1
            self._ack_rate.add(now)

    def nack(self, message_id: str, receipt: str) -> str:
        """Report a failed delivery now instead of waiting for the lease to run out.

        Counts as a redelivery. Returns "requeued", "dead_lettered" or "expired". Raises like ack.
        """
        _require_receipt(receipt)
        with self._lock:
            now = self._clock()
            self._housekeep(now)
            return self._fail(self._held(message_id, receipt), now, "nack")

    # ----- monitoring -----

    def dead_letters(self, limit: int = 100) -> list[DeadLetter]:
        """Dead letters, oldest first."""
        if not isinstance(limit, int) or isinstance(limit, bool) or limit < 1:
            raise InvalidArgument("limit must be a positive integer")
        with self._lock:
            self._housekeep(self._clock())
            # islice refuses a stop above sys.maxsize, and more than every dead letter means all of them.
            return list(itertools.islice(self._dead.values(), min(limit, len(self._dead))))

    def metrics(self) -> QueueMetrics:
        """A consistent snapshot. Counts come from counters kept on every change, not from scanning."""
        with self._lock:
            now = self._clock()
            self._housekeep(now)
            oldest = None
            for p in Priority:
                top = self._peek_ready(p)
                if top is not None and (oldest is None or top.enqueued_at < oldest):
                    oldest = top.enqueued_at
            return QueueMetrics(
                queue=self.name,
                ready={p.name: self._ready_count[p] for p in Priority},
                in_flight=self._in_flight,
                stored_bytes=self._bytes,
                dead_letters=len(self._dead),
                oldest_ready_age_seconds=0.0 if oldest is None else max(0.0, now - oldest),
                enqueued_total={p.name: self._enqueued_total[p] for p in Priority},
                acked_total={p.name: self._acked_total[p] for p in Priority},
                redelivered_total=dict(self._redelivered_total),
                dead_lettered_total=self._dead_lettered_total,
                dead_letters_dropped_total=self._dead_dropped_total,
                expired_total=self._expired_total,
                rejected_total=self._rejected_total,
                enqueue_rate_per_second=self._enqueue_rate.rate(now),
                ack_rate_per_second=self._ack_rate.rate(now),
                wait_seconds={p.name: self._wait_time[p].snapshot() for p in Priority},
                config=self._config,
            )

    def check_invariants(self) -> None:
        """Raise AssertionError if the bookkeeping disagrees with itself. Used by the tests."""
        with self._lock:
            ready = [0] * len(Priority)
            in_flight = []
            for m in self._messages.values():
                if m.state is State.READY:
                    ready[m.priority] += 1
                elif m.state is State.IN_FLIGHT:
                    in_flight.append(m)
                else:
                    raise AssertionError(f"stored message {m.id} has state {m.state}")
            assert ready == self._ready_count, (ready, self._ready_count)
            assert len(in_flight) == self._in_flight, (len(in_flight), self._in_flight)
            for p in Priority:
                live = [mid for _, mid in self._ready[p] if self._is_ready(mid)]
                assert len(live) == len(set(live)) == ready[p], f"{p.name}: each ready message needs one heap entry"
                assert len(self._ready[p]) == ready[p] + self._stale[p], f"{p.name}: stale count is off"
            leases = {(mid, delivery) for _, _, delivery, mid in self._leases}
            for m in in_flight:
                assert (m.id, m.deliveries) in leases, f"in-flight message {m.id} has no lease entry"
            assert self._bytes == sum(m.size for m in self._messages.values()), "byte count is off"
            settled = sum(self._acked_total) + self._dead_lettered_total + self._expired_total
            assert sum(self._enqueued_total) == sum(ready) + len(in_flight) + settled, "a message was lost or doubled"

    # ----- internals (caller holds self._lock) -----

    def _housekeep(self, now: float) -> None:
        """Apply every time-based change that is due."""
        while self._leases and self._leases[0][0] <= now:
            deadline, _, delivery, message_id = heapq.heappop(self._leases)
            msg = self._messages.get(message_id)
            if msg is not None and msg.state is State.IN_FLIGHT and msg.deliveries == delivery:
                # The failure happened at the deadline, so the outcome doesn't depend on when we look.
                self._fail(msg, deadline, "timeout")
        while self._expiry and self._expiry[0][0] <= now:
            _, _, message_id = heapq.heappop(self._expiry)
            msg = self._messages.get(message_id)
            if msg is not None and msg.state is State.READY:
                self._remove(msg)
                self._ready_count[msg.priority] -= 1
                self._stale[msg.priority] += 1
                self._expired_total += 1
            # An in-flight message past its TTL is handled when its lease ends (see _fail).
        self._compact()

    def _fail(self, msg: _Message, at: float, reason: str) -> str:
        """A delivery failed at time `at`: the lease deadline for a timeout, the call time for a nack."""
        self._in_flight -= 1
        msg.receipt = None
        if msg.expires_at is not None and msg.expires_at <= at:
            self._remove(msg)
            self._expired_total += 1
            return "expired"
        if msg.redeliveries >= self._config.max_redeliveries:
            self._remove(msg)
            msg.state = State.DEAD
            self._dead[msg.id] = DeadLetter(msg.id, msg.payload, msg.priority, msg.deliveries, reason)
            self._dead_lettered_total += 1
            self._trim_dead()
            return "dead_lettered"
        msg.redeliveries += 1
        self._redelivered_total[reason] += 1
        self._push_ready(msg)  # same seq, so it keeps its original place in line
        self._wakeup.notify()
        return "requeued"

    def _lease(self, msg: _Message, now: float, receipt: str) -> Delivery:
        msg.state = State.IN_FLIGHT
        msg.deliveries += 1
        if msg.deliveries == 1:  # the wait ends at the first delivery; counting redeliveries would count it again
            self._wait_time[msg.priority].observe(now - msg.enqueued_at)
        msg.receipt = receipt
        deadline = now + self._config.visibility_timeout
        earliest = self._next_lease_deadline()
        heapq.heappush(self._leases, (deadline, msg.seq, msg.deliveries, msg.id))
        self._in_flight += 1
        # Rule: no waiter sleeps past the earliest live lease deadline. Each caps its sleep at that
        # deadline when it goes to sleep, and only a new lease can make it earlier, so wake them all then.
        if earliest is None or deadline < earliest:
            self._wakeup.notify_all()
        return Delivery(msg.id, msg.payload, msg.priority, receipt, msg.deliveries)

    def _held(self, message_id: str, receipt: str | None) -> _Message:
        """The in-flight message an ack or nack refers to, or the reason it can't be acted on."""
        msg = self._messages.get(message_id)
        if msg is None:
            if message_id in self._dead:
                raise LeaseExpired(f"message {message_id} was moved to the dead-letter queue")
            raise MessageNotFound(f"no message {message_id} (unknown, already acked, or expired)")
        if msg.state is not State.IN_FLIGHT:
            raise LeaseExpired(f"the lease on message {message_id} ran out; it is back in line")
        if receipt is not None and receipt != msg.receipt:
            raise StaleReceipt(f"receipt is from an earlier delivery of message {message_id}")
        return msg

    def _remove(self, msg: _Message) -> None:
        """Delete a stored message and give back its bytes. Every removal goes through here, so the count can't drift."""
        del self._messages[msg.id]
        self._bytes -= msg.size

    def _push_ready(self, msg: _Message) -> None:
        msg.state = State.READY
        heapq.heappush(self._ready[msg.priority], (msg.seq, msg.id))
        self._ready_count[msg.priority] += 1

    def _peek_ready(self, p: Priority) -> _Message | None:
        """Oldest ready message of priority p, dropping stale entries on the way."""
        heap = self._ready[p]
        while heap:
            msg = self._messages.get(heap[0][1])
            if msg is not None and msg.state is State.READY:
                return msg
            heapq.heappop(heap)
            self._stale[p] -= 1
        return None

    def _pop_ready(self) -> _Message | None:
        for p in Priority:  # HIGH, MEDIUM, LOW
            msg = self._peek_ready(p)
            if msg is not None:
                heapq.heappop(self._ready[p])
                self._ready_count[p] -= 1
                return msg
        return None

    def _next_lease_deadline(self) -> float | None:
        while self._leases:
            deadline, _, delivery, message_id = self._leases[0]
            msg = self._messages.get(message_id)
            if msg is not None and msg.state is State.IN_FLIGHT and msg.deliveries == delivery:
                return deadline
            heapq.heappop(self._leases)
        return None

    def _is_ready(self, message_id: str) -> bool:
        msg = self._messages.get(message_id)
        return msg is not None and msg.state is State.READY

    def _is_live_lease(self, entry: tuple[float, int, int, str]) -> bool:
        msg = self._messages.get(entry[3])
        return msg is not None and msg.state is State.IN_FLIGHT and msg.deliveries == entry[2]

    def _compact(self) -> None:
        """Rebuild a heap once dead entries outnumber live ones, so memory stays bounded."""
        for p in Priority:
            if self._stale[p] > _COMPACT_MIN and self._stale[p] > self._ready_count[p]:
                self._ready[p] = [e for e in self._ready[p] if self._is_ready(e[1])]
                heapq.heapify(self._ready[p])
                self._stale[p] = 0
        if len(self._leases) > 2 * self._in_flight + _COMPACT_MIN:
            self._leases = [e for e in self._leases if self._is_live_lease(e)]
            heapq.heapify(self._leases)
        if len(self._expiry) > 2 * len(self._messages) + _COMPACT_MIN:
            self._expiry = [e for e in self._expiry if e[2] in self._messages]
            heapq.heapify(self._expiry)

    def _trim_dead(self) -> None:
        while len(self._dead) > self._config.max_dead_letters:
            self._dead.popitem(last=False)
            self._dead_dropped_total += 1


def _check_payload(payload: object) -> tuple[bytes | str, int]:
    if isinstance(payload, str):
        try:
            return payload, len(payload.encode("utf-8"))
        except UnicodeEncodeError:
            raise InvalidArgument("payload text must be valid Unicode (no lone surrogates)") from None
    if isinstance(payload, (bytes, bytearray, memoryview)):
        data = bytes(payload)  # copy, so the caller can't change it after enqueue
        return data, len(data)
    raise InvalidArgument(f"payload must be str or bytes, got {type(payload).__name__}")


def _require_receipt(receipt: object) -> None:
    """Refuse an ack or nack with no receipt: the id alone can't tell one delivery from another."""
    if not isinstance(receipt, str) or not receipt:
        raise InvalidArgument("receipt is required: pass the receipt from the delivery")


def _is_number(value: object) -> bool:
    if not isinstance(value, (int, float)) or isinstance(value, bool):
        return False
    try:
        return math.isfinite(value)
    except OverflowError:  # an int too big to turn into a float is not a usable number either
        return False


def _is_positive(value: object) -> bool:
    return _is_number(value) and value > 0
