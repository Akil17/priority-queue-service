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
    assert len(q._ready[Priority.LOW]) == 1  # all 3000 expire in one housekeeping pass; the rebuild keeps only "keep"
    assert q.dequeue().payload == "keep"


def test_lease_entries_of_acked_messages_are_removed(make_queue):
    q = make_queue(visibility_timeout=3600)
    # A lease that stays live at the top of the heap: stale entries below it are only removed by
    # compaction (a new lease also drops stale entries, but only from the top).
    q.enqueue("held")
    q.dequeue()
    for i in range(3000):
        q.enqueue(str(i))
        d = q.dequeue()
        q.ack(d.message_id, d.receipt)
    assert len(q._leases) <= 1027  # a call starts with at most 2 x 1 in flight + 1024 (_COMPACT_MIN), then dequeue adds 1


def test_ttl_entries_of_acked_messages_are_removed(make_queue):
    q = make_queue()
    for i in range(3000):
        q.enqueue(str(i), ttl_seconds=3600)
        d = q.dequeue()
        q.ack(d.message_id, d.receipt)
    assert len(q._expiry) <= 1025  # enqueue starts with at most 2 x 0 stored + 1024 (_COMPACT_MIN), then adds 1


def test_lease_entries_of_consumed_dead_letters_are_removed(make_queue):
    q = make_queue(visibility_timeout=3600, max_redeliveries=0)
    # As above, a held dead letter's lease stays live at the top of the heap.
    q.enqueue("held")
    d = q.dequeue()
    q.nack(d.message_id, d.receipt)
    q.dequeue_dead_letter()
    for i in range(3000):  # each round leaves two stale lease entries: the main delivery's and the dead letter's
        q.enqueue(str(i))
        d = q.dequeue()
        q.nack(d.message_id, d.receipt)
        letter = q.dequeue_dead_letter()
        q.ack_dead_letter(letter.message_id, letter.receipt)
    q.metrics()
    assert len(q._leases) <= 1026  # metrics rebuilds the heap past 2 x 1 held + 1024 (_COMPACT_MIN), and adds nothing
    assert q.metrics().dead_letters_consumed_total == 3000
