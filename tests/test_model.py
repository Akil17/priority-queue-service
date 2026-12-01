"""Random sequences of operations, checked step by step against a simple reference model.

The model shares no code with the queue. It stores messages in a plain dict and finds the next
one by sorting everything, which is slow but easy to see is right. Dead letters are a second
dict, consumed with the same rules, with at most max_dead_letters held at once. Any difference in whether enqueue is refused, what either
dequeue returns, what any ack or nack does, or what the metrics say fails the test with the seed.
"""

import math
import random

import pytest

from pqs import Priority, Queue, QueueConfig, QueueError
from tests.conftest import FakeClock

# Settings the runs change mid-run, and the values they pick from. max_dead_letters is small in some
# runs, so waiting dead letters are dropped; max_payload_bytes never matters for these 2 to 4 byte payloads.
SETTINGS = [
    ("visibility_timeout", [1.0, 5.0, 10.0]),
    ("max_redeliveries", [0, 1, 3]),
    ("max_messages", [3, 10, 10**6]),
    ("max_bytes", [10, 30, 10**9]),
    ("max_dead_letters", [1, 3, 10**6]),
]


class Model:
    def __init__(self, visibility_timeout, max_redeliveries, max_messages, max_bytes, max_dead_letters):
        self.vt = visibility_timeout
        self.max_redeliveries = max_redeliveries
        self.max_messages = max_messages
        self.max_bytes = max_bytes
        self.max_dead_letters = max_dead_letters
        self.msgs = {}  # id -> dict
        self.arrivals = 0  # also numbers dead letters: their place in the dead-letter line
        self.dead = {}  # id -> dict, waiting or held
        self.dead_lettered = 0
        self.consumed = 0
        self.dropped = 0
        self.enqueued = 0
        self.acked = 0
        self.expired = 0
        self.rejected = 0
        self.redelivered = {"timeout": 0, "nack": 0}

    def add(self, message_id, payload, priority, ttl, now):
        self.arrivals += 1
        self.enqueued += 1
        self.msgs[message_id] = {
            "id": message_id,
            "size": len(payload.encode("utf-8")),
            "priority": int(priority),
            "arrival": self.arrivals,
            "enqueued_at": now,
            "expires_at": None if ttl is None else now + ttl,
            "state": "ready",
            "deliveries": 0,
            "redeliveries": 0,
            "deadline": None,
            "receipt": None,
        }

    def refusal(self, payload, now):
        """Which limit refuses this payload ("messages" or "bytes"), or None if it fits."""
        self.settle(now)
        if len(self.msgs) >= self.max_messages:  # msgs holds only ready and in-flight messages
            return "messages"
        if self.stored_bytes() + len(payload.encode("utf-8")) > self.max_bytes:
            return "bytes"
        return None

    def stored_bytes(self):
        return sum(m["size"] for m in self.msgs.values())

    def settle(self, now):
        # Leases that ran out, main and dead-letter, in deadline order (then place in line): a failure can
        # dead-letter a message or return a letter, and the order decides the dead-letter line and what is dropped.
        expired = [m for m in [*self.msgs.values(), *self.dead.values()] if m["state"] == "in_flight" and m["deadline"] <= now]
        for m in sorted(expired, key=lambda m: (m["deadline"], m["arrival"])):
            if m["id"] in self.dead:
                self.fail_letter(m)
            else:
                self.fail(m, m["deadline"], "timeout")  # the failure happened at the deadline
        for m in [m for m in self.msgs.values() if m["state"] == "ready"]:
            if m["expires_at"] is not None and m["expires_at"] <= now:
                del self.msgs[m["id"]]
                self.expired += 1

    def fail(self, m, at, reason):
        del self.msgs[m["id"]]
        if m["expires_at"] is not None and m["expires_at"] <= at:
            self.expired += 1
            return "expired"
        if m["redeliveries"] >= self.max_redeliveries:
            self.arrivals += 1
            self.dead[m["id"]] = {"id": m["id"], "priority": m["priority"], "arrival": self.arrivals, "attempts": m["deliveries"],
                                  "reason": reason, "state": "ready", "deadline": None, "receipt": None}
            self.dead_lettered += 1
            self.trim()
            return "dead_lettered"
        m["redeliveries"] += 1
        self.redelivered[reason] += 1
        m.update(state="ready", receipt=None, deadline=None)
        self.msgs[m["id"]] = m
        return "requeued"

    def fail_letter(self, letter):
        letter.update(state="ready", receipt=None, deadline=None)  # no TTL, no retry limit; it keeps its place
        self.trim()
        return "requeued" if letter["id"] in self.dead else "dropped"

    def trim(self):
        waiting = sorted((x for x in self.dead.values() if x["state"] == "ready"), key=lambda x: x["arrival"])
        for x in waiting[: max(0, len(waiting) - self.max_dead_letters)]:  # the oldest waiting ones; held letters stay
            del self.dead[x["id"]]
            self.dropped += 1

    def dequeue_dead(self, now):
        self.settle(now)
        if sum(1 for x in self.dead.values() if x["state"] == "in_flight") >= self.max_dead_letters:
            return None  # workers hold max_dead_letters letters: nothing more is handed out, even if letters wait
        waiting = [x for x in self.dead.values() if x["state"] == "ready"]
        if not waiting:
            return None
        letter = min(waiting, key=lambda x: x["arrival"])
        letter.update(state="in_flight", deadline=now + self.vt)
        return letter

    def settle_dead_call(self, kind, message_id, receipt, now):
        if not isinstance(receipt, str) or not receipt:
            return "InvalidArgument"
        self.settle(now)
        letter = self.dead.get(message_id)
        if letter is None:
            return "MessageNotFound"
        if letter["state"] != "in_flight":
            return "LeaseExpired"
        if receipt != letter["receipt"]:
            return "StaleReceipt"
        if kind == "ack":
            del self.dead[message_id]
            self.consumed += 1
            return None
        return self.fail_letter(letter)

    def dequeue(self, now):
        self.settle(now)
        ready = [m for m in self.msgs.values() if m["state"] == "ready"]
        if not ready:
            return None
        m = sorted(ready, key=lambda m: (m["priority"], m["arrival"]))[0]
        m.update(state="in_flight", deadline=now + self.vt)
        m["deliveries"] += 1
        return m

    def settle_call(self, kind, message_id, receipt, now):
        if not isinstance(receipt, str) or not receipt:  # the receipt is looked at before anything else
            return "InvalidArgument"
        self.settle(now)
        m = self.msgs.get(message_id)
        if m is None:
            return "LeaseExpired" if message_id in self.dead else "MessageNotFound"
        if m["state"] != "in_flight":
            return "LeaseExpired"
        if receipt != m["receipt"]:
            return "StaleReceipt"
        if kind == "ack":
            del self.msgs[message_id]
            self.acked += 1
            return None
        return self.fail(m, now, "nack")

    def configure(self, now, name, value):
        # The queue's rule: new settings apply to the next dequeue or failure; current leases keep their deadlines.
        self.settle(now)  # failures already due are judged under the old settings
        if name == "visibility_timeout":
            self.vt = value
        else:
            setattr(self, name, value)  # max_redeliveries, max_messages, max_bytes or max_dead_letters
        self.trim()

    def ready_counts(self):
        counts = {p.name: 0 for p in Priority}
        for m in self.msgs.values():
            if m["state"] == "ready":
                counts[Priority(m["priority"]).name] += 1
        return counts

    def oldest_age(self, now):
        times = [m["enqueued_at"] for m in self.msgs.values() if m["state"] == "ready"]
        return 0.0 if not times else now - min(times)


def call(fn, *args):
    try:
        return fn(*args)
    except QueueError as exc:
        return type(exc).__name__


@pytest.mark.parametrize("seed", range(300))
def test_queue_matches_the_model(seed):
    rng = random.Random(seed)
    clock = FakeClock()
    vt = rng.choice([1.0, 5.0, 10.0])
    max_redeliveries = rng.choice([0, 1, 3])
    max_messages = rng.choice([3, 10, 10**6, 10**6])  # small limits in half the runs, so refused enqueues happen often
    max_bytes = rng.choice([10, 30, 10**9, 10**9])  # payloads are 2 to 4 bytes, so 10 and 30 bytes hold a few messages
    max_dead_letters = rng.choice([1, 3, 10**6, 10**6])  # small in half the runs, so waiting letters are dropped
    config = QueueConfig(
        visibility_timeout=vt, max_redeliveries=max_redeliveries, max_dead_letters=max_dead_letters, max_messages=max_messages, max_bytes=max_bytes
    )
    q = Queue("model", config, clock)
    model = Model(vt, max_redeliveries, max_messages, max_bytes, max_dead_letters)
    deliveries = []  # main and dead-letter deliveries: an ack or nack picks from both, so the wrong side is tried too
    letters = []  # the dead-letter deliveries alone

    for step in range(200):
        where = f"seed {seed}, step {step}"
        op = rng.random()
        if op < 0.30:
            priority = rng.choice(list(Priority))
            ttl = rng.choice([None, None, 1.0, 3.0, 7.0])
            payload = f"m{step}"
            refused = model.refusal(payload, clock.now)
            got = call(q.enqueue, payload, priority, ttl)
            assert (got == "QueueFull") == (refused is not None), where
            if refused:
                model.rejected += 1
            else:
                model.add(got, payload, priority, ttl, clock.now)
        elif op < 0.55:
            d = q.dequeue()
            expected = model.dequeue(clock.now)
            assert (d is None) == (expected is None), where
            if d is not None:
                assert (d.message_id, d.attempt, int(d.priority)) == (expected["id"], expected["deliveries"], expected["priority"]), where
                expected["receipt"] = d.receipt
                deliveries.append(d)
        elif op < 0.78:
            kind = "ack" if op < 0.70 else "nack"
            if deliveries and rng.random() < 0.9:
                d = rng.choice(deliveries)  # any delivery so far, so the receipt may be an old one
                message_id, receipt = d.message_id, d.receipt if rng.random() < 0.85 else rng.choice([None, ""])
            else:
                message_id, receipt = "unknown-id", rng.choice([None, "some-receipt"])
            fn = q.ack if kind == "ack" else q.nack
            got = call(fn, message_id, receipt)
            assert got == model.settle_call(kind, message_id, receipt, clock.now), where
        elif op < 0.82:
            name, values = rng.choice(SETTINGS)
            value = rng.choice(values)
            clock.advance(rng.choice([0.0, 0.5, vt]))  # so leases can run out just before the change
            q.configure(**{name: value})
            model.configure(clock.now, name, value)
        elif op < 0.85:
            d = q.dequeue_dead_letter()
            expected = model.dequeue_dead(clock.now)
            assert (d is None) == (expected is None), where
            if d is not None:
                got = (d.message_id, d.attempts, d.reason, int(d.priority))
                assert got == (expected["id"], expected["attempts"], expected["reason"], expected["priority"]), where
                expected["receipt"] = d.receipt
                deliveries.append(d)
                letters.append(d)
        elif op < 0.88:
            kind = "ack" if op < 0.87 else "nack"
            pick = rng.random()
            if letters and pick < 0.5:
                d = letters[-1]  # the latest dead-letter delivery, so many of these calls succeed
            elif deliveries and pick < 0.9:
                d = rng.choice(deliveries)  # any delivery, main or dead-letter, so the receipt may be old or from the other side
            else:
                d = None
            if d is not None:
                message_id, receipt = d.message_id, d.receipt if rng.random() < 0.85 else rng.choice([None, ""])
            else:
                message_id, receipt = "unknown-id", rng.choice([None, "some-receipt"])
            fn = q.ack_dead_letter if kind == "ack" else q.nack_dead_letter
            got = call(fn, message_id, receipt)
            assert got == model.settle_dead_call(kind, message_id, receipt, clock.now), where
        else:
            clock.advance(rng.choice([0.5, 1.0, vt, rng.uniform(0, 2 * vt)]))

        q.check_invariants()
        m = q.metrics()
        model.settle(clock.now)
        assert m.ready == model.ready_counts(), where
        assert m.in_flight == sum(1 for x in model.msgs.values() if x["state"] == "in_flight"), where
        assert m.stored_bytes == model.stored_bytes(), where
        assert sum(m.enqueued_total.values()) == model.enqueued, where
        assert sum(m.acked_total.values()) == model.acked, where
        assert (m.expired_total, m.dead_lettered_total) == (model.expired, model.dead_lettered), where
        held = sum(1 for x in model.dead.values() if x["state"] == "in_flight")
        assert (m.dead_letters, m.dead_letters_in_flight) == (len(model.dead), held), where
        assert (m.dead_letters_consumed_total, m.dead_letters_dropped_total) == (model.consumed, model.dropped), where
        assert m.redelivered_total == model.redelivered, where
        assert m.rejected_total == model.rejected, where
        assert math.isclose(m.oldest_ready_age_seconds, model.oldest_age(clock.now)), where

    listed = [(d.message_id, d.attempts, d.reason) for d in q.dead_letters(limit=10**6)]
    assert listed == [(x["id"], x["attempts"], x["reason"]) for x in sorted(model.dead.values(), key=lambda x: x["arrival"])]
