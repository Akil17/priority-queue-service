"""One named queue: its data model and every state change, all under one lock.

Message life cycle:

    enqueue -> READY --dequeue--> IN_FLIGHT --ack--> deleted
                 ^                    |
                 |   lease ran out    |  (or nack)
                 +---- or nack -------+--> redeliveries used up --> DEAD (dead-letter line)
                                      +--> TTL passed            --> deleted, counted as expired

Dead letters are consumed with the same contract, from a line of their own:

    DEAD --dequeue_dead_letter--> HELD --ack_dead_letter--> deleted, counted as consumed
     ^                              |
     +---- lease ran out or nack ---+   no retry limit and no TTL; it keeps its place in line

The dead-letter line is first in, first out by the time a message was dead-lettered. max_dead_letters
limits it twice: at most that many letters wait (past it the oldest waiting one is dropped and counted),
and workers hold at most that many at once (at that limit dequeue_dead_letter hands out nothing).
In the code a dead letter moves from _messages to _dead, and inside it is READY or IN_FLIGHT
like any message. Both kinds of lease share one heap, so one lookup finds what an entry refers to.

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
    DeadLetterDelivery,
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

_DEAD_LINE = len(Priority)  # index of the dead-letter line, after the three priority lines
_LINES = len(Priority) + 1


@dataclass(slots=True, eq=False)
class _Message:
    """One stored message: its payload, its place in line, its times and its current delivery."""

    id: str
    payload: bytes | str
    size: int  # payload bytes (UTF-8 for text), counted in Queue._bytes
    priority: Priority
    seq: int  # place in its line: arrival number inside a priority (FIFO); a dead letter gets a new one when it moves
    enqueued_at: float
    expires_at: float | None
    state: State = State.READY
    deliveries: int = 0  # times handed to a consumer, dead-letter deliveries included; matches lease entries to the current delivery
    redeliveries: int = 0  # times put back in line after a failure
    receipt: str | None = None  # receipt of the current delivery, while IN_FLIGHT
    letter: DeadLetter | None = None  # set when it is dead-lettered: what dead_letters() shows, attempts frozen at the move


class Queue:
    """A priority queue with leases, retries, a dead-letter store, TTL and metrics.

    Thread-safe: every public method takes self._lock. Different queues never share a lock.

    Where things are (category: names):
      locking: _lock, _wakeup (waiting dequeues), _dead_wakeup (waiting dead-letter workers)
      storing messages: _messages, _seq, _ready, _ready_count, _stale;
        _remove, _push_ready, _peek_ready, _pop_ready, _find, _is_ready
      timers: _leases, _expiry; _leased, _next_lease_deadline
      counts and limits: _in_flight, _bytes, _dead_in_flight, max_messages and max_bytes (checked in enqueue); _takeable
      metrics counters and rates: the eight _*_total counters, _enqueue_rate, _ack_rate, _wait_time
      producers: enqueue
      consumers: dequeue, ack, nack; _lease (dead letters too), _held
      dead-letter workers: dequeue_dead_letter, ack_dead_letter, nack_dead_letter; _held_letter
      dead-letter store: _dead (and the dead-letter line in _ready); _trim_dead
      outcomes of a failed delivery: _fail
      cleanup: _housekeep, _compact
      the dequeue loop: _take
      internals (caller holds self._lock): the underscore methods under that banner
      checks: check_invariants
      admin and monitoring: config, configure; dead_letters, metrics
    """

    def __init__(self, name: str, config: QueueConfig | None = None, clock: Clock = time.monotonic) -> None:
        self.name = name
        self._config = config or QueueConfig()
        self._clock = clock

        # ----- locking -----
        self._lock = threading.Lock()
        self._wakeup = threading.Condition(self._lock)  # waiting dequeues sleep on this
        # Dead-letter workers wait on their own condition (same lock), so a notify() meant for one kind can't wake the other.
        self._dead_wakeup = threading.Condition(self._lock)

        # ----- storing messages -----
        self._seq = 0
        self._messages: dict[str, _Message] = {}  # every READY and IN_FLIGHT message
        # One heap of (seq, id) per priority, then one for the dead-letter line. A message that expires while
        # waiting leaves its entry behind ("stale"); entries are checked against the store when they reach the top.
        self._ready: list[list[tuple[int, str]]] = [[] for _ in range(_LINES)]
        self._ready_count = [0] * _LINES
        self._stale = [0] * _LINES

        # ----- timers -----
        # (deadline, seq, delivery number, id), for main and dead-letter deliveries. Entries for acked or redelivered messages go stale.
        self._leases: list[tuple[float, int, int, str]] = []
        self._expiry: list[tuple[float, int, str]] = []  # (expires_at, seq, id), TTL messages only

        # ----- counts and limits -----
        self._in_flight = 0
        self._bytes = 0  # sum of size over _messages; dead letters are not counted

        # ----- dead-letter store -----
        self._dead: collections.OrderedDict[str, _Message] = collections.OrderedDict()  # dead letters, waiting or held, oldest first

        # ----- counts and limits: dead letters held by workers -----
        self._dead_in_flight = 0  # dead letters held by a worker

        # ----- metrics counters and rates -----
        self._enqueued_total = [0] * len(Priority)
        self._acked_total = [0] * len(Priority)
        self._redelivered_total = {"timeout": 0, "nack": 0}
        self._dead_lettered_total = 0
        self._dead_dropped_total = 0
        self._dead_consumed_total = 0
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
            old, self._config = self._config, new
            self._trim_dead()
            if new.max_dead_letters > old.max_dead_letters:  # a worker waiting at the held limit may take a letter now
                self._dead_wakeup.notify_all()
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
        return self._take(Priority, self._wakeup, wait_seconds)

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

    # ----- dead-letter workers: the same contract, on the dead-letter line -----

    def dequeue_dead_letter(self, wait_seconds: float = 0.0) -> DeadLetterDelivery | None:
        """Take the oldest waiting dead letter (by when it was dead-lettered, whatever its priority).

        Leased like dequeue: hidden for visibility_timeout seconds; ack_dead_letter deletes it, and a nack
        or a lease that runs out puts it back in its place. No retry limit and no TTL apply to it.
        Workers hold at most max_dead_letters letters at once. At that limit this behaves as if nothing
        were waiting: it returns None, or waits until a held letter is acked or returned or the cap is raised.
        """
        return self._take((_DEAD_LINE,), self._dead_wakeup, wait_seconds)

    def ack_dead_letter(self, message_id: str, receipt: str) -> None:
        """Delete a held dead letter for good and count it as consumed.

        Raises InvalidArgument if the receipt is missing or not a string,
        MessageNotFound if the id is not a dead letter (unknown, consumed, dropped, or still in the main queue),
        LeaseExpired if no worker holds it (its lease ran out, or it was never taken),
        StaleReceipt if the receipt is from another delivery.
        """
        _require_receipt(receipt)
        with self._lock:
            self._housekeep(self._clock())
            msg = self._held_letter(message_id, receipt)
            del self._dead[msg.id]
            self._dead_in_flight -= 1
            self._dead_consumed_total += 1
            self._dead_wakeup.notify()  # one fewer held: a worker waiting at the held limit may take a letter now

    def nack_dead_letter(self, message_id: str, receipt: str) -> str:
        """Put a held dead letter back in its place now. Raises like ack_dead_letter.

        Returns "requeued", or "dropped" if the line was full and it was the oldest waiting letter.
        """
        _require_receipt(receipt)
        with self._lock:
            now = self._clock()
            self._housekeep(now)
            return self._fail(self._held_letter(message_id, receipt), now, "nack")

    # ----- monitoring -----

    def dead_letters(self, limit: int = 100) -> list[DeadLetter]:
        """Dead letters in the store, waiting or held, oldest first. Read-only: it takes nothing and shows no receipt."""
        if not isinstance(limit, int) or isinstance(limit, bool) or limit < 1:
            raise InvalidArgument("limit must be a positive integer")
        with self._lock:
            self._housekeep(self._clock())
            # islice refuses a stop above sys.maxsize, and more than every dead letter means all of them.
            return [m.letter for m in itertools.islice(self._dead.values(), min(limit, len(self._dead)))]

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
                dead_letters_in_flight=self._dead_in_flight,
                oldest_ready_age_seconds=0.0 if oldest is None else max(0.0, now - oldest),
                enqueued_total={p.name: self._enqueued_total[p] for p in Priority},
                acked_total={p.name: self._acked_total[p] for p in Priority},
                redelivered_total=dict(self._redelivered_total),
                dead_lettered_total=self._dead_lettered_total,
                dead_letters_dropped_total=self._dead_dropped_total,
                dead_letters_consumed_total=self._dead_consumed_total,
                expired_total=self._expired_total,
                rejected_total=self._rejected_total,
                enqueue_rate_per_second=self._enqueue_rate.rate(now),
                ack_rate_per_second=self._ack_rate.rate(now),
                wait_seconds={p.name: self._wait_time[p].snapshot() for p in Priority},
                config=self._config,
            )

    # ----- checks: what the bookkeeping must agree on (used by the tests) -----

    def check_invariants(self) -> None:
        """Raise AssertionError if the bookkeeping disagrees with itself. Used by the tests."""
        with self._lock:
            ready = [0] * _LINES  # waiting in each priority line, then in the dead-letter line
            in_flight, held = [], []  # main deliveries, and dead letters held by a worker
            assert all(m.letter is None for m in self._messages.values()), "a dead letter is in the main store"
            assert all(m.letter is not None for m in self._dead.values()), "a live message is in the dead-letter store"
            for m in [*self._messages.values(), *self._dead.values()]:
                if m.state is State.READY:
                    ready[m.priority if m.letter is None else _DEAD_LINE] += 1
                elif m.state is State.IN_FLIGHT:
                    (in_flight if m.letter is None else held).append(m)
                else:
                    raise AssertionError(f"stored message {m.id} has state {m.state}")
            assert ready == self._ready_count, (ready, self._ready_count)
            assert len(in_flight) == self._in_flight, (len(in_flight), self._in_flight)
            assert len(held) == self._dead_in_flight, (len(held), self._dead_in_flight)
            for line, name in enumerate([p.name for p in Priority] + ["dead-letter line"]):
                live = [mid for _, mid in self._ready[line] if self._is_ready(mid)]
                assert len(live) == len(set(live)) == ready[line], f"{name}: each ready message needs one heap entry"
                assert len(self._ready[line]) == ready[line] + self._stale[line], f"{name}: stale count is off"
            leases = {(mid, delivery) for _, _, delivery, mid in self._leases}
            for m in in_flight + held:
                assert (m.id, m.deliveries) in leases, f"in-flight message {m.id} has no lease entry"
            assert self._bytes == sum(m.size for m in self._messages.values()), "byte count is off"
            settled = sum(self._acked_total) + self._dead_lettered_total + self._expired_total
            assert sum(self._enqueued_total) == sum(ready[:_DEAD_LINE]) + len(in_flight) + settled, "a message was lost or doubled"
            assert ready[_DEAD_LINE] <= self._config.max_dead_letters, "more letters wait than max_dead_letters"
            dead_settled = self._dead_consumed_total + self._dead_dropped_total
            assert self._dead_lettered_total == len(self._dead) + dead_settled, "a dead letter was lost or doubled"

    # ----- the dequeue loop, shared by dequeue and dequeue_dead_letter -----

    def _take(self, lines, wakeup: threading.Condition, wait_seconds: float):
        """The dequeue loop for both kinds of consumer: lease the first message waiting in `lines`, or wait on `wakeup`."""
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
                msg = self._pop_ready(lines) if self._takeable(lines) else None
                if msg is not None:
                    return self._lease(msg, now, receipt)
                remaining = give_up_at - time.monotonic()
                if remaining <= 0:
                    return None
                next_deadline = self._next_lease_deadline()
                if next_deadline is not None:
                    # Nothing else wakes this waiter when a lease runs out, so sleep no longer than that.
                    remaining = min(remaining, max(next_deadline - now, 0.001))
                wakeup.wait(remaining)

    # ----- internals (caller holds self._lock) -----

    # ----- cleanup: applies due timeouts and expiries -----

    def _housekeep(self, now: float) -> None:
        """Apply every time-based change that is due."""
        while self._leases and self._leases[0][0] <= now:
            deadline, _, delivery, message_id = heapq.heappop(self._leases)
            msg = self._leased(message_id, delivery)
            if msg is not None:
                # The failure happened at the deadline, so the outcome doesn't depend on when anyone looks.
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

    # ----- outcomes of a failed delivery -----

    def _fail(self, msg: _Message, at: float, reason: str) -> str:
        """A delivery failed at time `at`: the lease deadline for a timeout, the call time for a nack."""
        if msg.letter is not None:
            # A dead letter: no TTL, no retry limit, and not a redelivery of the main queue. Back to its place in its line.
            msg.receipt = None
            self._dead_in_flight -= 1
            self._push_ready(msg)  # same seq: ahead of letters dead-lettered after it
            self._trim_dead()  # it counts toward the cap again, and may be the oldest waiting one
            # Wake a worker even if it was dropped: one fewer is held, so a worker waiting at the held limit may take one.
            self._dead_wakeup.notify()
            return "requeued" if msg.id in self._dead else "dropped"
        self._in_flight -= 1
        msg.receipt = None
        if msg.expires_at is not None and msg.expires_at <= at:
            self._remove(msg)
            self._expired_total += 1
            return "expired"
        if msg.redeliveries >= self._config.max_redeliveries:
            self._remove(msg)
            msg.letter = DeadLetter(msg.id, msg.payload, msg.priority, msg.deliveries, reason)
            self._seq += 1
            msg.seq = self._seq  # the dead-letter line is ordered by when a message was dead-lettered
            self._dead[msg.id] = msg
            self._push_ready(msg)
            self._dead_lettered_total += 1
            self._trim_dead()
            self._dead_wakeup.notify()
            return "dead_lettered"
        msg.redeliveries += 1
        self._redelivered_total[reason] += 1
        self._push_ready(msg)  # same seq, so it keeps its original place in line
        self._wakeup.notify()
        return "requeued"

    # ----- consumers: leasing a message, and checking a receipt -----

    def _lease(self, msg: _Message, now: float, receipt: str) -> Delivery | DeadLetterDelivery:
        msg.state = State.IN_FLIGHT
        msg.deliveries += 1  # also for a dead letter, so a lease entry left from its main delivery can't match this one
        if msg.deliveries == 1:  # the wait ends at the first delivery; counting redeliveries would count it again
            self._wait_time[msg.priority].observe(now - msg.enqueued_at)
        msg.receipt = receipt
        deadline = now + self._config.visibility_timeout
        earliest = self._next_lease_deadline()
        heapq.heappush(self._leases, (deadline, msg.seq, msg.deliveries, msg.id))
        # Rule: no waiter sleeps past the earliest live lease deadline. Each caps its sleep at that
        # deadline when it goes to sleep, and only a new lease can make it earlier, so wake them all then.
        # Waiters on both channels cap at the earliest lease of either kind: a main lease running out can make a dead letter.
        if earliest is None or deadline < earliest:
            self._wakeup.notify_all()
            self._dead_wakeup.notify_all()
        if msg.letter is None:
            self._in_flight += 1
            return Delivery(msg.id, msg.payload, msg.priority, receipt, msg.deliveries)
        self._dead_in_flight += 1
        d = msg.letter
        return DeadLetterDelivery(d.message_id, d.payload, d.priority, d.attempts, d.reason, receipt)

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

    def _held_letter(self, message_id: str, receipt: str) -> _Message:
        """The held dead letter a dead-letter ack or nack refers to, or the reason it can't be acted on."""
        msg = self._dead.get(message_id)
        if msg is None:
            raise MessageNotFound(f"no dead letter {message_id} (unknown, already consumed, dropped, or not dead-lettered)")
        if msg.state is not State.IN_FLIGHT:
            raise LeaseExpired(f"dead letter {message_id} is not held: its lease ran out, or it was never taken")
        if receipt != msg.receipt:
            raise StaleReceipt(f"receipt is not from the current delivery of dead letter {message_id}")
        return msg

    # ----- storing messages: remove, push and peek at ready entries -----

    def _remove(self, msg: _Message) -> None:
        """Delete a stored message and give back its bytes. Every removal goes through here, so the count can't drift."""
        del self._messages[msg.id]
        self._bytes -= msg.size

    def _push_ready(self, msg: _Message) -> None:
        line = msg.priority if msg.letter is None else _DEAD_LINE
        msg.state = State.READY
        heapq.heappush(self._ready[line], (msg.seq, msg.id))
        self._ready_count[line] += 1

    def _peek_ready(self, line: int) -> _Message | None:
        """Oldest ready message of a line (a priority, or the dead-letter line), dropping stale entries on the way."""
        heap = self._ready[line]
        while heap:
            msg = self._find(heap[0][1])
            if msg is not None and msg.state is State.READY:
                return msg
            heapq.heappop(heap)
            self._stale[line] -= 1
        return None

    # ----- counts and limits: may a dead-letter worker take one more -----

    def _takeable(self, lines) -> bool:
        """False while workers hold max_dead_letters letters and `lines` is the dead-letter line. The main lines are always takeable."""
        if lines != (_DEAD_LINE,):
            return True
        return self._dead_in_flight < self._config.max_dead_letters

    # ----- storing messages: pop a ready entry, find a message -----

    def _pop_ready(self, lines) -> _Message | None:
        for line in lines:  # HIGH, MEDIUM, LOW for dequeue; the dead-letter line for dequeue_dead_letter
            msg = self._peek_ready(line)
            if msg is not None:
                heapq.heappop(self._ready[line])
                self._ready_count[line] -= 1
                return msg
        return None

    def _find(self, message_id: str) -> _Message | None:
        """A stored message, in the main queue or the dead-letter store. An id is never in both."""
        msg = self._messages.get(message_id)
        return msg if msg is not None else self._dead.get(message_id)

    # ----- timers: which lease entry is live, and the next deadline -----

    def _leased(self, message_id: str, delivery: int) -> _Message | None:
        """The message a lease entry belongs to, if the entry is its current lease; None for a stale entry."""
        msg = self._find(message_id)
        return msg if msg is not None and msg.state is State.IN_FLIGHT and msg.deliveries == delivery else None

    def _next_lease_deadline(self) -> float | None:
        while self._leases:
            deadline, _, delivery, message_id = self._leases[0]
            if self._leased(message_id, delivery) is not None:
                return deadline
            heapq.heappop(self._leases)
        return None

    # ----- storing messages: is an entry ready -----

    def _is_ready(self, message_id: str) -> bool:
        msg = self._find(message_id)
        return msg is not None and msg.state is State.READY

    # ----- cleanup: rebuilds heaps that hold dead entries -----

    def _compact(self) -> None:
        """Rebuild a heap once dead entries outnumber live ones, so memory stays bounded."""
        for line in range(_LINES):
            if self._stale[line] > _COMPACT_MIN and self._stale[line] > self._ready_count[line]:
                self._ready[line] = [e for e in self._ready[line] if self._is_ready(e[1])]
                heapq.heapify(self._ready[line])
                self._stale[line] = 0
        if len(self._leases) > 2 * (self._in_flight + self._dead_in_flight) + _COMPACT_MIN:
            self._leases = [e for e in self._leases if self._leased(e[3], e[2]) is not None]
            heapq.heapify(self._leases)
        if len(self._expiry) > 2 * len(self._messages) + _COMPACT_MIN:
            self._expiry = [e for e in self._expiry if e[2] in self._messages]
            heapq.heapify(self._expiry)

    # ----- dead-letter store: trimming and drops -----

    def _trim_dead(self) -> None:
        """Drop the oldest waiting dead letters past max_dead_letters. Held letters don't count, and are never dropped."""
        while self._ready_count[_DEAD_LINE] > self._config.max_dead_letters:
            msg = self._pop_ready((_DEAD_LINE,))  # the top of the line is the oldest waiting letter
            del self._dead[msg.id]
            self._dead_dropped_total += 1


# ----- input checks (module-level helpers) -----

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
