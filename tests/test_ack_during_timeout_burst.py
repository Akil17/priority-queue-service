"""An ack that reaches the queue before its lease deadline, while another call is clearing a burst of timeouts.

Runs on the real clock, because the time that matters is real time spent waiting for the queue's lock,
which a FakeClock cannot show. The clock can also skip forward, so a 30 s lease runs out without the
test waiting 30 s; the skip stands for 30 s in which no call reaches the queue.
"""

import threading
import time

import pytest

from pqs import LeaseExpired, Priority, Queue, QueueConfig

VISIBILITY_TIMEOUT = 30.0
CRASHED_LEASES = 200_000  # leases held by consumers that crash; clearing them takes well over 50 ms
PRODUCER_LEAD = 0.100  # the producer's call starts this long before the slow consumer's deadline
ACK_LEAD = 0.050  # the slow consumer sends its ack this long before its deadline
JOIN_LIMIT = 30.0


class SkippingClock:
    """The real monotonic clock, plus time the test skips forward."""

    def __init__(self) -> None:
        self.skipped = 0.0

    def __call__(self) -> float:
        return time.monotonic() + self.skipped

    def skip_to(self, reading: float) -> None:
        self.skipped += max(0.0, reading - self())


def test_an_ack_sent_before_the_deadline_is_not_refused_while_another_call_clears_timeouts():
    clock = SkippingClock()
    q = Queue("jobs", QueueConfig(visibility_timeout=VISIBILITY_TIMEOUT, max_messages=CRASHED_LEASES + 2), clock)

    # Consumers take every HIGH message and crash without acking; their leases run out together.
    for _ in range(CRASHED_LEASES):
        q.enqueue("x", Priority.HIGH)
    slow_job = q.enqueue("slow job", Priority.LOW)
    for _ in range(CRASHED_LEASES):
        assert q.dequeue() is not None
    time.sleep(0.2)  # every crashed lease now ends at least 0.2 s before the slow job's lease

    # A healthy consumer takes the slow job. Its deadline is at least leased_from + VISIBILITY_TIMEOUT.
    leased_from = clock()
    delivery = q.dequeue()
    assert delivery is not None and delivery.message_id == slow_job
    deadline = leased_from + VISIBILITY_TIMEOUT

    # No call reaches the queue until just before the slow job's deadline. Then a producer enqueues:
    # its call clears every crashed lease while it holds the queue's lock.
    clock.skip_to(deadline - PRODUCER_LEAD)
    producer = threading.Thread(target=lambda: q.enqueue("new", Priority.MEDIUM), daemon=True)
    producer.start()
    while producer.is_alive() and not q._lock.locked():  # wait until the producer holds the lock
        pass

    # The healthy consumer finishes and acks before its deadline, while the producer still holds the lock.
    time.sleep(max(0.0, deadline - ACK_LEAD - clock()))
    assert producer.is_alive(), "the burst was cleared in under 50 ms on this machine; raise CRASHED_LEASES"
    sent = clock()
    assert sent < deadline

    try:
        q.ack(delivery.message_id, delivery.receipt)
    except LeaseExpired as exc:
        pytest.fail(
            f"an ack sent {deadline - sent:.3f} s before the deadline was refused "
            f"{clock() - deadline:.3f} s after it, having waited for the lock the producer held: {exc}"
        )
    finally:
        producer.join(JOIN_LIMIT)
        assert not producer.is_alive()

    assert q.metrics().ready["LOW"] == 0  # the slow job is done; it is not back in line for a second delivery
    q.check_invariants()
