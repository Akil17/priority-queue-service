"""Dead heap entries are cleaned up, so a long-running queue's memory stays bounded.

These tests look at private heaps on purpose: the public behaviour is the same either way,
and only the size shows the leak.
"""

from pqs import Priority


def test_entries_of_messages_that_expired_while_waiting_are_removed(make_queue, clock):
    q = make_queue()
    for i in range(3000):
        q.enqueue(str(i), "LOW", ttl_seconds=1)
    q.enqueue("keep", "LOW")
    clock.advance(2)
    q.metrics()  # applies the expiries, then compacts
    assert len(q._ready[Priority.LOW]) < 1100
    assert q.dequeue().payload == "keep"


def test_lease_entries_of_acked_messages_are_removed(make_queue):
    q = make_queue(visibility_timeout=3600)
    # A lease that stays live at the top of the heap: stale entries below it are only removed by
    # compaction (a new lease also drops stale entries, but only from the top).
    q.enqueue("held")
    q.dequeue()
    for i in range(3000):
        q.enqueue(str(i))
        q.ack(q.dequeue().message_id)
    assert len(q._leases) < 1100


def test_ttl_entries_of_acked_messages_are_removed(make_queue):
    q = make_queue()
    for i in range(3000):
        q.enqueue(str(i), ttl_seconds=3600)
        q.ack(q.dequeue().message_id)
    assert len(q._expiry) < 1100
