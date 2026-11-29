"""Priority order, FIFO inside a priority, and where redelivered messages go."""

import pytest

from pqs import InvalidArgument, Priority


def drain(q):
    out = []
    while (d := q.dequeue()) is not None:
        out.append(d)
    return out


def test_highest_priority_first_then_fifo(make_queue):
    q = make_queue()
    for payload, priority in [("l1", "LOW"), ("m1", "MEDIUM"), ("h1", "HIGH"), ("l2", "LOW"), ("h2", "HIGH"), ("m2", "MEDIUM")]:
        q.enqueue(payload, priority)
    assert [d.payload for d in drain(q)] == ["h1", "h2", "m1", "m2", "l1", "l2"]


def test_fifo_within_one_priority(make_queue):
    q = make_queue()
    for i in range(500):
        q.enqueue(str(i), Priority.MEDIUM)
    assert [d.payload for d in drain(q)] == [str(i) for i in range(500)]


def test_a_late_high_message_jumps_a_long_low_backlog(make_queue):
    q = make_queue()
    for i in range(1000):
        q.enqueue(f"low-{i}", "LOW")
    q.enqueue("urgent", "HIGH")
    assert q.dequeue().payload == "urgent"


def test_redelivered_messages_keep_their_original_place(make_queue, clock):
    # A plain FIFO list would put B in front of A here: A's lease ends first and goes to the
    # front, then B's ends and goes in front of A.
    q = make_queue(visibility_timeout=30)
    for name in "ABC":
        q.enqueue(name, "HIGH")
    q.dequeue()  # A
    clock.advance(1)
    q.dequeue()  # B
    clock.advance(30)  # both leases have run out
    assert [d.payload for d in drain(q)] == ["A", "B", "C"]


def test_expired_lease_goes_back_before_the_next_pick(make_queue, clock):
    # Priority inversion check: a HIGH message whose lease just ran out must beat a waiting LOW one.
    q = make_queue(visibility_timeout=10)
    q.enqueue("high", "HIGH")
    assert q.dequeue().payload == "high"
    q.enqueue("low", "LOW")
    clock.advance(10)  # exactly at the deadline counts as ran out
    d = q.dequeue()
    assert (d.payload, d.attempt) == ("high", 2)
    assert q.dequeue().payload == "low"


def test_empty_queue_returns_none(make_queue):
    assert make_queue().dequeue() is None


@pytest.mark.parametrize("value, expected", [("high", Priority.HIGH), (" Low ", Priority.LOW), (Priority.MEDIUM, Priority.MEDIUM)])
def test_priority_names_are_accepted(value, expected):
    assert Priority.parse(value) is expected


@pytest.mark.parametrize("value", ["urgent", "", 1, None, 0.5])
def test_unknown_priorities_are_rejected(make_queue, value):
    with pytest.raises(InvalidArgument):
        make_queue().enqueue("x", value)
