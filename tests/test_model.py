"""Random sequences of operations, checked step by step against a simple reference model.

The model shares no code with the queue. It stores messages in a plain dict and finds the next
one by sorting everything, which is slow but easy to see is right. Any difference in whether
enqueue is refused, what dequeue returns, what ack/nack does, or what the metrics say fails
the test with the seed.
"""

import math
import random

import pytest

from pqs import Priority, Queue, QueueConfig, QueueError
from tests.conftest import FakeClock

# Settings the runs change mid-run, and the values they pick from. max_dead_letters stays high so no
# dead letter is dropped; max_payload_bytes never matters for these 2 to 4 byte payloads.
SETTINGS = [
    ("visibility_timeout", [1.0, 5.0, 10.0]),
    ("max_redeliveries", [0, 1, 3]),
    ("max_messages", [3, 10, 10**6]),
    ("max_bytes", [10, 30, 10**9]),
]


class Model:
    def __init__(self, visibility_timeout, max_redeliveries, max_messages, max_bytes):
        self.vt = visibility_timeout
        self.max_redeliveries = max_redeliveries
        self.max_messages = max_messages
        self.max_bytes = max_bytes
        self.msgs = {}  # id -> dict
        self.arrivals = 0
        self.dead = set()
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
        expired_leases = [m for m in self.msgs.values() if m["state"] == "in_flight" and m["deadline"] <= now]
        for m in expired_leases:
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
            self.dead.add(m["id"])
            return "dead_lettered"
        m["redeliveries"] += 1
        self.redelivered[reason] += 1
        m.update(state="ready", receipt=None, deadline=None)
        self.msgs[m["id"]] = m
        return "requeued"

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
            setattr(self, name, value)  # max_redeliveries, max_messages or max_bytes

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
    config = QueueConfig(
        visibility_timeout=vt, max_redeliveries=max_redeliveries, max_dead_letters=10**6, max_messages=max_messages, max_bytes=max_bytes
    )
    q = Queue("model", config, clock)
    model = Model(vt, max_redeliveries, max_messages, max_bytes)
    deliveries = []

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
        assert (m.expired_total, m.dead_lettered_total) == (model.expired, len(model.dead)), where
        assert m.redelivered_total == model.redelivered, where
        assert m.rejected_total == model.rejected, where
        assert math.isclose(m.oldest_ready_age_seconds, model.oldest_age(clock.now)), where

    assert {d.message_id for d in q.dead_letters(limit=10**6)} == model.dead
