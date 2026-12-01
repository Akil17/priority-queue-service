"""Visibility timeout, ack and nack rules, retries, the dead-letter store, TTL and input checks."""

import math

import pytest

from pqs import DeadLetter, InvalidArgument, LeaseExpired, MessageNotFound, PayloadTooLarge, Priority, QueueConfig, QueueFull, StaleReceipt
from pqs.models import MAX_PAYLOAD_BYTES

# ----- visibility timeout -----


def test_dequeued_message_is_hidden_until_its_lease_runs_out(make_queue, clock):
    q = make_queue(visibility_timeout=30)
    mid = q.enqueue("job")
    first = q.dequeue()
    assert (first.message_id, first.attempt) == (mid, 1)
    assert q.dequeue() is None
    clock.advance(29.999)
    assert q.dequeue() is None
    clock.advance(0.001)
    again = q.dequeue()
    assert (again.message_id, again.attempt) == (mid, 2)
    assert again.receipt != first.receipt


def test_acked_message_never_comes_back(make_queue, clock):
    q = make_queue(visibility_timeout=5)
    q.enqueue("job")
    d = q.dequeue()
    q.ack(d.message_id, d.receipt)
    clock.advance(100)
    assert q.dequeue() is None
    m = q.metrics()
    assert (m.in_flight, m.acked_total["MEDIUM"], m.redelivered_total["timeout"]) == (0, 1, 0)


# ----- ack rules -----


def test_ack_of_unknown_or_already_acked_id_is_not_found(make_queue):
    q = make_queue()
    with pytest.raises(MessageNotFound):
        q.ack("nope", "any-receipt")
    q.enqueue("job")
    d = q.dequeue()
    q.ack(d.message_id, d.receipt)
    with pytest.raises(MessageNotFound):
        q.ack(d.message_id, d.receipt)


def test_ack_after_the_lease_ran_out_is_rejected_and_the_message_is_redelivered(make_queue, clock):
    q = make_queue(visibility_timeout=5)
    q.enqueue("job")
    d = q.dequeue()
    clock.advance(5)
    with pytest.raises(LeaseExpired):
        q.ack(d.message_id, d.receipt)
    assert q.dequeue().attempt == 2


def test_late_ack_with_an_old_receipt_does_not_remove_the_new_delivery(make_queue, clock):
    q = make_queue(visibility_timeout=5)
    q.enqueue("job")
    a = q.dequeue()
    clock.advance(5)
    b = q.dequeue()  # redelivered to consumer B
    with pytest.raises(StaleReceipt):
        q.ack(a.message_id, a.receipt)
    q.ack(b.message_id, b.receipt)
    assert q.metrics().acked_total["MEDIUM"] == 1


@pytest.mark.parametrize("receipt", [None, "", 7, b"abc"], ids=["None", "empty", "int", "bytes"])
def test_ack_without_a_receipt_is_refused_and_changes_nothing(make_queue, clock, receipt):
    # The id alone can't tell consumer A's delivery from B's, so an ack must carry the receipt.
    q = make_queue(visibility_timeout=5)
    q.enqueue("job")
    a = q.dequeue()
    clock.advance(5)
    b = q.dequeue()
    with pytest.raises(InvalidArgument, match="receipt is required"):
        q.ack(b.message_id, receipt)
    m = q.metrics()
    assert (m.in_flight, m.acked_total["MEDIUM"]) == (1, 0)  # still in flight, still B's
    with pytest.raises(StaleReceipt):
        q.ack(a.message_id, a.receipt)
    q.ack(b.message_id, b.receipt)  # the current holder's ack still works
    assert q.metrics().acked_total["MEDIUM"] == 1


def test_a_missing_receipt_is_refused_before_anything_else_is_looked_at(make_queue, clock):
    q = make_queue(visibility_timeout=5, max_redeliveries=0)
    with pytest.raises(InvalidArgument):
        q.ack("nope", None)  # unknown id: the receipt is still checked first
    q.enqueue("job")
    d = q.dequeue()
    clock.advance(5)  # dead-lettered: a receipt would give LeaseExpired
    with pytest.raises(InvalidArgument):
        q.ack(d.message_id, None)
    with pytest.raises(InvalidArgument):
        q.nack(d.message_id, None)
    with pytest.raises(LeaseExpired):
        q.ack(d.message_id, d.receipt)


def test_nack_puts_the_message_back_now_and_counts_a_redelivery(make_queue):
    q = make_queue(visibility_timeout=300)
    q.enqueue("job")
    d = q.dequeue()
    assert q.nack(d.message_id, d.receipt) == "requeued"
    again = q.dequeue()
    assert again.attempt == 2
    assert q.metrics().redelivered_total == {"timeout": 0, "nack": 1}
    with pytest.raises(StaleReceipt):
        q.nack(again.message_id, d.receipt)


def test_nack_of_a_message_not_in_flight_is_rejected(make_queue, clock):
    q = make_queue(visibility_timeout=5)
    q.enqueue("job")
    d = q.dequeue()
    clock.advance(5)
    with pytest.raises(LeaseExpired):
        q.nack(d.message_id, d.receipt)
    with pytest.raises(MessageNotFound):
        q.nack("nope", "any-receipt")


@pytest.mark.parametrize("receipt", [None, "", 7, b"abc"], ids=["None", "empty", "int", "bytes"])
def test_nack_without_a_receipt_is_refused_and_changes_nothing(make_queue, clock, receipt):
    q = make_queue(visibility_timeout=5)
    q.enqueue("job")
    a = q.dequeue()
    clock.advance(5)
    b = q.dequeue()
    with pytest.raises(InvalidArgument, match="receipt is required"):
        q.nack(b.message_id, receipt)
    m = q.metrics()
    assert (m.in_flight, m.redelivered_total["nack"]) == (1, 0)  # still in flight, still B's
    with pytest.raises(StaleReceipt):
        q.nack(a.message_id, a.receipt)
    assert q.nack(b.message_id, b.receipt) == "requeued"  # the current holder's nack still works


# ----- retry limit and dead-letter store -----


def fail_once(q, clock, how):
    d = q.dequeue()
    assert d is not None
    if how == "nack":
        return d, q.nack(d.message_id, d.receipt)
    clock.advance(q.config.visibility_timeout)
    q.metrics()  # any call applies the timeout
    return d, None


@pytest.mark.parametrize("how", ["timeout", "nack"])
def test_retry_limit_boundary(make_queue, clock, how):
    q = make_queue(visibility_timeout=10, max_redeliveries=2)
    mid = q.enqueue("poison", "HIGH")
    for attempt in (1, 2):  # failures 1 and 2 put it back
        d, _ = fail_once(q, clock, how)
        assert d.attempt == attempt
        assert q.metrics().ready["HIGH"] == 1
    d, outcome = fail_once(q, clock, how)  # failure 3 exceeds 2 redeliveries
    assert d.attempt == 3
    if how == "nack":
        assert outcome == "dead_lettered"
    assert q.dequeue() is None
    m = q.metrics()
    assert (m.dead_letters, m.dead_lettered_total, m.redelivered_total[how]) == (1, 1, 2)
    [dead] = q.dead_letters()
    assert (dead.message_id, dead.attempts, dead.reason, dead.payload) == (mid, 3, how, "poison")
    with pytest.raises(LeaseExpired):
        q.ack(mid, d.receipt)


def test_zero_redeliveries_dead_letters_on_the_first_failure(make_queue, clock):
    q = make_queue(visibility_timeout=10, max_redeliveries=0)
    q.enqueue("job")
    fail_once(q, clock, "timeout")
    assert q.dequeue() is None
    assert q.metrics().dead_lettered_total == 1


def test_full_dead_letter_store_drops_the_oldest_and_counts_it(make_queue):
    q = make_queue(max_redeliveries=0, max_dead_letters=2)
    ids = [q.enqueue(str(i)) for i in range(3)]
    for _ in ids:
        d = q.dequeue()
        q.nack(d.message_id, d.receipt)
    assert [d.message_id for d in q.dead_letters()] == ids[1:]
    m = q.metrics()
    assert (m.dead_letters, m.dead_lettered_total, m.dead_letters_dropped_total) == (2, 3, 1)
    q.configure(max_dead_letters=1)
    assert [d.message_id for d in q.dead_letters()] == ids[2:]
    assert q.metrics().dead_letters_dropped_total == 2


def test_dead_letters_limit(make_queue):
    q = make_queue(max_redeliveries=0)
    for i in range(5):
        q.enqueue(str(i))
        d = q.dequeue()
        q.nack(d.message_id, d.receipt)
    assert len(q.dead_letters(limit=3)) == 3
    assert len(q.dead_letters(limit=10**30)) == 5  # more than itertools.islice accepts
    with pytest.raises(InvalidArgument):
        q.dead_letters(limit=0)


# ----- TTL -----


def test_message_that_waits_past_its_ttl_is_deleted_and_counted(make_queue, clock):
    q = make_queue()
    q.enqueue("stale", "HIGH", ttl_seconds=5)
    q.enqueue("fresh", "LOW")
    clock.advance(5)  # exactly at the TTL counts as expired
    assert q.dequeue().payload == "fresh"
    m = q.metrics()
    assert (m.expired_total, m.ready["HIGH"], m.dead_lettered_total) == (1, 0, 0)


def test_ttl_passing_while_in_flight_still_allows_the_ack(make_queue, clock):
    q = make_queue(visibility_timeout=30)
    q.enqueue("job", ttl_seconds=5)
    d = q.dequeue()
    clock.advance(10)
    q.ack(d.message_id, d.receipt)
    assert (q.metrics().acked_total["MEDIUM"], q.metrics().expired_total) == (1, 0)


@pytest.mark.parametrize("how", ["timeout", "nack"])
def test_failed_message_past_its_ttl_expires_instead_of_retrying(make_queue, clock, how):
    q = make_queue(visibility_timeout=30, max_redeliveries=5)
    q.enqueue("job", ttl_seconds=5)
    d = q.dequeue()
    if how == "nack":
        clock.advance(10)
        assert q.nack(d.message_id, d.receipt) == "expired"
    else:
        clock.advance(30)
    assert q.dequeue() is None
    m = q.metrics()
    assert (m.expired_total, m.dead_lettered_total, m.in_flight) == (1, 0, 0)


# ----- size limit -----


def test_enqueue_at_the_limit_is_refused_and_counted(make_queue):
    q = make_queue(max_messages=2)
    q.enqueue("a")
    q.enqueue("b")
    with pytest.raises(QueueFull):
        q.enqueue("c")  # exactly at the limit
    m = q.metrics()
    assert (m.ready["MEDIUM"], m.enqueued_total["MEDIUM"], m.rejected_total) == (2, 2, 1)


def test_in_flight_messages_count_toward_the_limit(make_queue):
    q = make_queue(max_messages=2)
    q.enqueue("a")
    q.enqueue("b")
    q.dequeue()
    q.dequeue()
    with pytest.raises(QueueFull):
        q.enqueue("c")
    assert q.metrics().in_flight == 2


@pytest.mark.parametrize("how", ["ack", "dead-letter"])
def test_settling_a_message_frees_one_slot(make_queue, how):
    q = make_queue(max_redeliveries=0, max_messages=2)
    q.enqueue("a")
    q.enqueue("b")
    d = q.dequeue()
    if how == "ack":
        q.ack(d.message_id, d.receipt)
    else:
        assert q.nack(d.message_id, d.receipt) == "dead_lettered"
    q.enqueue("c")
    with pytest.raises(QueueFull):
        q.enqueue("d")


@pytest.mark.parametrize("limit", [{"max_messages": 1}, {"max_bytes": 3}], ids=["messages", "bytes"])
@pytest.mark.parametrize("how", ["ttl", "timeout"])
def test_a_message_that_just_expired_or_was_dead_lettered_frees_its_slot(make_queue, clock, how, limit):
    # enqueue applies due changes before it checks the limits. No other call runs between the clock
    # moving and this enqueue, so checking first would count a message that is already gone.
    q = make_queue(visibility_timeout=5, max_redeliveries=0, **limit)  # either limit holds just "old"
    q.enqueue("old", ttl_seconds=5 if how == "ttl" else None)
    if how == "timeout":
        q.dequeue()  # never acked; with no redeliveries left it is dead-lettered at its deadline
    clock.advance(5)
    q.enqueue("new")
    m = q.metrics()
    assert (m.ready["MEDIUM"], m.rejected_total) == (1, 0)
    assert (m.expired_total, m.dead_lettered_total) == ((1, 0) if how == "ttl" else (0, 1))


def test_lowering_the_limit_keeps_stored_messages_and_refuses_new_ones(make_queue):
    q = make_queue(max_messages=10)
    for payload in "abc":
        q.enqueue(payload)
    a = q.dequeue()
    q.configure(max_messages=2)
    m = q.metrics()
    assert (m.ready["MEDIUM"], m.in_flight) == (2, 1)  # nothing was dropped
    with pytest.raises(QueueFull):
        q.enqueue("x")
    q.ack(a.message_id, a.receipt)  # 2 left: still at the new limit
    with pytest.raises(QueueFull):
        q.enqueue("x")
    b = q.dequeue()
    q.ack(b.message_id, b.receipt)
    q.enqueue("d")
    assert [q.dequeue().payload, q.dequeue().payload] == ["c", "d"]


@pytest.mark.parametrize("name", ["max_messages", "max_bytes"])
@pytest.mark.parametrize("value", [0, -1, 2.5, True, None])
def test_bad_size_limits_are_rejected_and_the_old_one_kept(make_queue, name, value):
    q = make_queue(**{name: 5})
    with pytest.raises(InvalidArgument):
        q.configure(**{name: value})
    assert getattr(q.config, name) == 5


# ----- byte limit: payload bytes of ready + in-flight messages -----


def test_enqueue_that_would_pass_the_byte_limit_is_refused_and_counted(make_queue):
    q = make_queue(max_bytes=10)
    q.enqueue("123456")
    with pytest.raises(QueueFull, match="bytes"):
        q.enqueue("12345")  # one byte over
    q.enqueue(b"1234")  # exactly fits
    with pytest.raises(QueueFull, match="bytes"):
        q.enqueue("x")
    m = q.metrics()
    assert (m.stored_bytes, sum(m.ready.values()), m.rejected_total) == (10, 2, 2)


def test_in_flight_messages_count_toward_the_byte_limit(make_queue):
    q = make_queue(max_bytes=10)
    q.enqueue("1234567890")
    q.dequeue()
    assert q.metrics().stored_bytes == 10
    with pytest.raises(QueueFull):
        q.enqueue("x")


@pytest.mark.parametrize(
    "how, outcome",  # outcome: (acked, expired, dead-lettered)
    [("ack", (1, 0, 0)), ("ttl", (0, 1, 0)), ("expired-in-flight", (0, 1, 0)), ("dead-letter", (0, 0, 1))],
)
def test_bytes_are_given_back_when_a_message_leaves(make_queue, clock, how, outcome):
    q = make_queue(visibility_timeout=5, max_redeliveries=0, max_bytes=10)
    q.enqueue("1234567890", ttl_seconds=3 if how in ("ttl", "expired-in-flight") else None)
    if how != "ttl":
        d = q.dequeue()
    if how == "ack":
        q.ack(d.message_id, d.receipt)
    else:
        clock.advance(5)  # TTL passes while ready, or the lease runs out (past the TTL: expired; else dead-lettered)
    m = q.metrics()
    assert (m.acked_total["MEDIUM"], m.expired_total, m.dead_lettered_total) == outcome
    assert m.stored_bytes == 0
    q.enqueue("abcdefghij")  # the whole budget is free again


def test_lowering_the_byte_limit_keeps_stored_messages_and_refuses_new_ones(make_queue):
    q = make_queue(max_bytes=100)
    for payload in ["aaaa", "bbbb", "cccc"]:
        q.enqueue(payload)
    a = q.dequeue()
    q.configure(max_bytes=5)
    m = q.metrics()
    assert (m.stored_bytes, m.ready["MEDIUM"], m.in_flight) == (12, 2, 1)  # nothing was dropped
    with pytest.raises(QueueFull):
        q.enqueue("x")
    q.ack(a.message_id, a.receipt)
    b = q.dequeue()
    q.ack(b.message_id, b.receipt)  # 4 bytes left
    q.enqueue("x")  # 5: exactly the new limit
    with pytest.raises(QueueFull):
        q.enqueue("y")


def test_max_payload_bytes_has_a_ceiling(make_queue):
    assert QueueConfig().max_payload_bytes == MAX_PAYLOAD_BYTES
    with pytest.raises(InvalidArgument, match="at most"):
        QueueConfig(max_payload_bytes=MAX_PAYLOAD_BYTES + 1)
    q = make_queue(max_payload_bytes=MAX_PAYLOAD_BYTES)
    with pytest.raises(InvalidArgument):
        q.configure(max_payload_bytes=MAX_PAYLOAD_BYTES + 1)
    assert q.config.max_payload_bytes == MAX_PAYLOAD_BYTES


# ----- settings -----


def test_new_visibility_timeout_applies_to_the_next_dequeue_only(make_queue, clock):
    q = make_queue(visibility_timeout=10)
    q.enqueue("a")
    q.enqueue("b")
    q.dequeue()  # a: 10 s lease
    q.configure(visibility_timeout=100)
    q.dequeue()  # b: 100 s lease
    clock.advance(10)
    assert q.dequeue().payload == "a"
    clock.advance(50)
    assert q.dequeue() is None


@pytest.mark.parametrize("changes", [{"colour": "red"}, {"visibility_timeout": 0}, {"max_redeliveries": -1}, {"max_redeliveries": 1.5}])
def test_bad_settings_are_rejected_and_old_ones_kept(make_queue, changes):
    q = make_queue(visibility_timeout=7)
    with pytest.raises(InvalidArgument):
        q.configure(**changes)
    assert q.config.visibility_timeout == 7


# ----- input checks -----


def test_payload_size_limit(make_queue):
    q = make_queue(max_payload_bytes=4)
    q.enqueue(b"1234")
    with pytest.raises(PayloadTooLarge):
        q.enqueue("12345")
    with pytest.raises(PayloadTooLarge):
        q.enqueue("ééé")  # 6 bytes in UTF-8


def test_bytes_payload_is_copied(make_queue):
    q = make_queue()
    data = bytearray(b"abc")
    q.enqueue(data)
    data[0] = ord("z")
    assert q.dequeue().payload == b"abc"


@pytest.mark.parametrize("payload", [None, 5, {"a": 1}])
def test_payload_must_be_text_or_bytes(make_queue, payload):
    with pytest.raises(InvalidArgument):
        make_queue().enqueue(payload)


@pytest.mark.parametrize("ttl", [0, -1, math.nan, math.inf, True, "5"])
def test_bad_ttl_is_rejected(make_queue, ttl):
    with pytest.raises(InvalidArgument):
        make_queue().enqueue("x", ttl_seconds=ttl)


@pytest.mark.parametrize("wait", [-1, 20.5, math.nan, "1"])
def test_bad_wait_is_rejected(make_queue, wait):
    with pytest.raises(InvalidArgument):
        make_queue().dequeue(wait_seconds=wait)


# ----- found in review: outcomes must not depend on when anyone looks -----


@pytest.mark.parametrize("look_after", [2, 20])
def test_timeout_outcome_does_not_depend_on_when_anyone_looks(make_queue, clock, look_after):
    # The lease ends at +1, nine seconds before the TTL, so this is a failed delivery:
    # dead-lettered, whether the next call comes at +2 or at +20.
    q = make_queue(visibility_timeout=1, max_redeliveries=0)
    q.enqueue("poison", ttl_seconds=10)
    q.dequeue()
    clock.advance(look_after)
    m = q.metrics()
    assert (m.dead_lettered_total, m.expired_total, m.dead_letters) == (1, 0, 1)


def test_requeued_message_can_then_expire_while_waiting(make_queue, clock):
    q = make_queue(visibility_timeout=1, max_redeliveries=5)
    q.enqueue("job", ttl_seconds=10)
    q.dequeue()
    clock.advance(20)  # lease failed at +1 (requeued), TTL passed at +10 while it waited
    m = q.metrics()
    assert (m.redelivered_total["timeout"], m.expired_total, sum(m.ready.values())) == (1, 1, 0)


def test_dead_letters_applies_due_timeouts_itself(make_queue, clock):
    q = make_queue(visibility_timeout=1, max_redeliveries=0)
    mid = q.enqueue("job")
    q.dequeue()
    clock.advance(1)
    assert [d.message_id for d in q.dead_letters()] == [mid]  # no other call needed first


def test_text_that_is_not_valid_unicode_is_rejected(make_queue):
    with pytest.raises(InvalidArgument):
        make_queue().enqueue("\ud800")


def test_configure_judges_failures_already_due_under_the_old_settings(make_queue, clock):
    q = make_queue(visibility_timeout=1, max_redeliveries=0)
    q.enqueue("job")
    q.dequeue()
    clock.advance(1)  # the lease ran out while max_redeliveries was 0
    q.configure(max_redeliveries=3)
    m = q.metrics()
    assert (m.dead_lettered_total, sum(m.ready.values())) == (1, 0)


# ----- found in review: new times start after housekeeping, which can be slow -----


def test_a_lease_is_timed_from_after_housekeeping(make_queue, clock):
    # Putting a burst of timed-out leases back in line once took over 100 ms, longer than a short
    # lease. Here dequeue's housekeeping takes 5 s: the 10 s lease must run from 1005, not 1000.
    q = make_queue(visibility_timeout=10)
    q.enqueue("job")  # at 1000
    clock.pass_after_next_reading(5)
    d = q.dequeue()
    clock.advance(7)  # 1012: past 1000 + 10, before 1005 + 10
    q.ack(d.message_id, d.receipt)
    assert q.metrics().wait_seconds["MEDIUM"].sum == 5  # the wait also ends after housekeeping


def test_a_ttl_is_timed_from_after_housekeeping(make_queue, clock):
    q = make_queue()
    clock.pass_after_next_reading(5)
    q.enqueue("job", ttl_seconds=10)  # read at 1000, stored at 1005
    clock.advance(7)  # 1012: past 1000 + 10, before 1005 + 10
    m = q.metrics()
    assert (m.ready["MEDIUM"], m.expired_total, m.oldest_ready_age_seconds) == (1, 0, 7)  # still there, enqueued at 1005
    assert q.dequeue().payload == "job"


# ----- consuming dead letters: the same contract as the main queue, on a line of their own -----


def dead_letter(q, payload, priority="MEDIUM", **enqueue_args):
    """Enqueue, take and nack one message on a queue with max_redeliveries=0, so it is dead-lettered now."""
    mid = q.enqueue(payload, priority, **enqueue_args)
    d = q.dequeue()
    assert d.message_id == mid and q.nack(mid, d.receipt) == "dead_lettered"
    return mid


def test_a_dead_letter_is_delivered_acked_and_counted_as_consumed(make_queue):
    q = make_queue(max_redeliveries=0)
    assert q.dequeue_dead_letter() is None
    mid = dead_letter(q, b"\x00raw", "HIGH")
    d = q.dequeue_dead_letter()
    assert (d.message_id, d.payload, d.priority, d.attempts, d.reason) == (mid, b"\x00raw", Priority.HIGH, 1, "nack")
    assert isinstance(d, DeadLetter) and d.receipt
    m = q.metrics()
    assert (m.dead_letters, m.dead_letters_in_flight, m.dead_letters_consumed_total) == (1, 1, 0)
    q.ack_dead_letter(mid, d.receipt)
    assert q.dequeue_dead_letter() is None and q.dead_letters() == []
    m = q.metrics()
    assert (m.dead_letters, m.dead_letters_in_flight, m.dead_letters_consumed_total, m.dead_lettered_total) == (0, 0, 1, 1)
    assert (m.in_flight, m.acked_total["HIGH"], m.ack_rate_per_second) == (0, 0, 0.0)  # the main queue's counts are untouched


def test_dead_letters_come_out_in_the_order_they_were_dead_lettered_whatever_their_priority(make_queue):
    q = make_queue(max_redeliveries=0)
    q.enqueue("low", "LOW")
    low = q.dequeue()
    q.enqueue("high", "HIGH")
    q.nack(low.message_id, low.receipt)  # LOW is dead-lettered first
    high = q.dequeue()
    q.nack(high.message_id, high.receipt)
    first, second = q.dequeue_dead_letter(), q.dequeue_dead_letter()
    assert [(first.payload, first.priority), (second.payload, second.priority)] == [("low", Priority.LOW), ("high", Priority.HIGH)]


@pytest.mark.parametrize("how", ["timeout", "nack"])
def test_a_failed_dead_letter_delivery_keeps_its_place_in_line(make_queue, clock, how):
    q = make_queue(visibility_timeout=10, max_redeliveries=0)
    a, b = dead_letter(q, "a"), dead_letter(q, "b")
    d = q.dequeue_dead_letter()
    assert d.message_id == a
    if how == "nack":
        assert q.nack_dead_letter(a, d.receipt) == "requeued"
    else:
        clock.advance(10)
    assert [q.dequeue_dead_letter().message_id, q.dequeue_dead_letter().message_id] == [a, b]


def test_a_dead_letter_is_hidden_until_its_lease_runs_out(make_queue, clock):
    q = make_queue(visibility_timeout=30, max_redeliveries=0)
    mid = dead_letter(q, "job")
    first = q.dequeue_dead_letter()
    clock.advance(29.999)
    assert q.dequeue_dead_letter() is None
    clock.advance(0.001)  # exactly at the deadline counts as run out
    with pytest.raises(LeaseExpired):
        q.ack_dead_letter(mid, first.receipt)
    again = q.dequeue_dead_letter()
    assert (again.message_id, again.attempts) == (mid, 1)  # attempts counts main-queue deliveries, frozen at the move
    assert again.receipt != first.receipt
    with pytest.raises(StaleReceipt):
        q.ack_dead_letter(mid, first.receipt)
    q.ack_dead_letter(mid, again.receipt)


def test_a_dead_letter_has_no_retry_limit(make_queue, clock):
    q = make_queue(visibility_timeout=10, max_redeliveries=0)
    mid = dead_letter(q, "job")
    for i in range(10):
        d = q.dequeue_dead_letter()
        assert (d.message_id, d.attempts, d.reason) == (mid, 1, "nack")
        if i % 2:
            assert q.nack_dead_letter(mid, d.receipt) == "requeued"
        else:
            clock.advance(10)
    m = q.metrics()
    assert (m.dead_letters, m.dead_lettered_total, m.redelivered_total) == (1, 1, {"timeout": 0, "nack": 0})
    assert [x.attempts for x in q.dead_letters()] == [1]


@pytest.mark.parametrize("how", ["timeout", "nack"])
def test_a_dead_letter_past_its_ttl_is_not_expired(make_queue, clock, how):
    q = make_queue(visibility_timeout=10, max_redeliveries=0)
    mid = dead_letter(q, "job", ttl_seconds=5)
    clock.advance(20)  # the TTL passed while it waited in the dead-letter line
    d = q.dequeue_dead_letter()
    assert d.message_id == mid
    if how == "nack":
        assert q.nack_dead_letter(mid, d.receipt) == "requeued"
    else:
        clock.advance(10)  # the TTL also passed before this delivery failed
    m = q.metrics()
    assert (m.expired_total, m.dead_letters, m.dead_letters_in_flight) == (0, 1, 0)
    assert q.dequeue_dead_letter().message_id == mid


def test_a_dead_letter_lease_uses_the_current_visibility_timeout(make_queue, clock):
    q = make_queue(visibility_timeout=10, max_redeliveries=0)
    mid = dead_letter(q, "job")
    q.configure(visibility_timeout=100)
    d = q.dequeue_dead_letter()
    clock.advance(99)
    q.ack_dead_letter(mid, d.receipt)


def test_a_dead_letter_lease_is_timed_from_after_housekeeping(make_queue, clock):
    q = make_queue(visibility_timeout=10, max_redeliveries=0)
    mid = dead_letter(q, "job")  # at 1000
    clock.pass_after_next_reading(5)
    d = q.dequeue_dead_letter()  # read at 1000, leased at 1005
    clock.advance(7)  # 1012: past 1000 + 10, before 1005 + 10
    q.ack_dead_letter(mid, d.receipt)


def test_an_old_main_lease_does_not_time_out_the_held_dead_letter(make_queue, clock):
    # The message is nacked into the dead-letter line under a main lease that ends at 1010. Its entry is
    # still in the lease heap. A worker takes the letter at 1005 (lease to 1015): at 1010 nothing may happen.
    q = make_queue(visibility_timeout=10, max_redeliveries=0)
    mid = dead_letter(q, "job")
    clock.advance(5)
    d = q.dequeue_dead_letter()
    clock.advance(5)
    assert q.metrics().dead_letters_in_flight == 1
    assert q.dequeue_dead_letter() is None
    q.ack_dead_letter(mid, d.receipt)


def test_a_held_dead_letter_comes_back_though_other_leases_were_made_meanwhile(make_queue, clock):
    # Making a lease looks at the earliest lease entry; a held dead letter's entry must not be taken for a stale one.
    q = make_queue(visibility_timeout=10, max_redeliveries=0)
    mid = dead_letter(q, "letter")
    q.dequeue_dead_letter()
    clock.advance(1)
    q.enqueue("job")
    q.dequeue()  # a main lease, made while the dead letter's lease is the earliest
    clock.advance(9)
    again = q.dequeue_dead_letter()
    assert again is not None and again.message_id == mid


def test_dead_letters_lists_waiting_and_held_letters_and_shows_no_receipt(make_queue):
    q = make_queue(max_redeliveries=0)
    a, b = dead_letter(q, "a"), dead_letter(q, "b")
    held = q.dequeue_dead_letter()
    listed = q.dead_letters()
    assert [x.message_id for x in listed] == [a, b]
    assert all(type(x) is DeadLetter for x in listed) and not any(hasattr(x, "receipt") for x in listed)
    assert q.dequeue_dead_letter().message_id == b  # listing took nothing
    q.ack_dead_letter(a, held.receipt)
    assert [x.message_id for x in q.dead_letters()] == [b]


@pytest.mark.parametrize("call", ["ack", "nack"])
def test_a_main_ack_or_nack_with_a_dead_letter_receipt_is_refused_and_the_letter_stays_held(make_queue, call):
    q = make_queue(max_redeliveries=0)
    mid = dead_letter(q, "job")
    d = q.dequeue_dead_letter()
    with pytest.raises(LeaseExpired, match="moved to the dead-letter queue"):
        getattr(q, call)(mid, d.receipt)
    m = q.metrics()
    assert (m.dead_letters, m.dead_letters_in_flight, m.in_flight, m.acked_total["MEDIUM"]) == (1, 1, 0, 0)
    q.ack_dead_letter(mid, d.receipt)  # the worker's hold was untouched
    with pytest.raises(MessageNotFound):  # consumed: gone, as if acked
        q.ack(mid, d.receipt)
    with pytest.raises(MessageNotFound):
        q.ack_dead_letter(mid, d.receipt)


@pytest.mark.parametrize("call", ["ack_dead_letter", "nack_dead_letter"])
def test_a_dead_letter_ack_or_nack_on_a_live_message_is_refused_and_it_stays_in_flight(make_queue, call):
    q = make_queue()
    mid = q.enqueue("job")
    d = q.dequeue()
    with pytest.raises(MessageNotFound):
        getattr(q, call)(mid, d.receipt)
    m = q.metrics()
    assert (m.in_flight, m.dead_letters, m.redelivered_total["nack"]) == (1, 0, 0)
    q.ack(mid, d.receipt)


@pytest.mark.parametrize("call", ["ack_dead_letter", "nack_dead_letter"])
def test_dead_letter_ack_and_nack_rules(make_queue, call):
    q = make_queue(max_redeliveries=0)
    settle = getattr(q, call)
    with pytest.raises(MessageNotFound):
        settle("nope", "any-receipt")
    mid = dead_letter(q, "job")
    with pytest.raises(LeaseExpired):  # waiting, not held
        settle(mid, "any-receipt")
    d = q.dequeue_dead_letter()
    with pytest.raises(StaleReceipt):
        settle(mid, "not-the-receipt")
    for receipt in (None, "", 7, b"abc"):
        with pytest.raises(InvalidArgument, match="receipt is required"):
            settle(mid, receipt)
    assert q.metrics().dead_letters_in_flight == 1  # none of the refusals changed anything
    settle(mid, d.receipt)


@pytest.mark.parametrize("wait", [-1, 20.5, math.nan, "1"])
def test_bad_wait_on_dequeue_dead_letter_is_rejected(make_queue, wait):
    with pytest.raises(InvalidArgument):
        make_queue().dequeue_dead_letter(wait_seconds=wait)


# ----- a full dead-letter line: only waiting letters count, and held ones are never dropped -----


def test_a_new_failure_drops_the_oldest_waiting_letter_not_the_held_one(make_queue):
    q = make_queue(max_redeliveries=0, max_dead_letters=2)
    a, b, c = (dead_letter(q, x) for x in "abc")  # a is dropped: 2 may wait
    assert [x.message_id for x in q.dead_letters()] == [b, c]
    held = q.dequeue_dead_letter()  # b; only c waits now
    d = dead_letter(q, "d")
    e = dead_letter(q, "e")  # c, d, e would wait: c is dropped, b stays held
    assert [x.message_id for x in q.dead_letters()] == [b, d, e]  # the store holds 3: the cap counts waiting letters only
    m = q.metrics()
    assert (m.dead_letters, m.dead_letters_in_flight, m.dead_letters_dropped_total) == (3, 1, 2)
    q.ack_dead_letter(held.message_id, held.receipt)
    assert q.metrics().dead_letters_consumed_total == 1
    for gone in (a, c):  # a dropped letter is gone from both sides
        with pytest.raises(MessageNotFound):
            q.ack_dead_letter(gone, "any-receipt")
        with pytest.raises(MessageNotFound):
            q.ack(gone, "any-receipt")


@pytest.mark.parametrize("how", ["timeout", "nack"])
def test_a_held_letter_returning_to_a_full_line_drops_the_oldest_waiting_one(make_queue, clock, how):
    q = make_queue(visibility_timeout=10, max_redeliveries=0, max_dead_letters=2)
    a, b = dead_letter(q, "a"), dead_letter(q, "b")
    held_a = q.dequeue_dead_letter()  # leased until 1010
    clock.advance(5)
    held_b = q.dequeue_dead_letter()  # leased until 1015
    if how == "nack":
        assert q.nack_dead_letter(a, held_a.receipt) == "requeued"
    else:
        clock.advance(5)  # a's lease runs out
    c = dead_letter(q, "c")  # a and c wait: the line is full
    if how == "nack":
        assert q.nack_dead_letter(b, held_b.receipt) == "requeued"
    else:
        clock.advance(5)  # b's lease runs out
    assert [x.message_id for x in q.dead_letters()] == [b, c]  # a, b and c would wait: a, the oldest, was dropped
    m = q.metrics()
    assert (m.dead_letters, m.dead_letters_in_flight, m.dead_letters_dropped_total) == (2, 0, 1)


@pytest.mark.parametrize("how", ["timeout", "nack"])
def test_a_returning_letter_that_is_the_oldest_waiting_one_is_dropped_itself(make_queue, clock, how):
    q = make_queue(visibility_timeout=10, max_redeliveries=0, max_dead_letters=2)
    a, b = dead_letter(q, "a"), dead_letter(q, "b")
    d = q.dequeue_dead_letter()  # a
    c = dead_letter(q, "c")  # b and c wait: the line is full
    if how == "nack":
        assert q.nack_dead_letter(a, d.receipt) == "dropped"  # a keeps its place, so it is the oldest waiting one
    else:
        clock.advance(10)
    assert [x.message_id for x in q.dead_letters()] == [b, c]
    m = q.metrics()
    assert (m.dead_letters, m.dead_letters_in_flight, m.dead_letters_dropped_total) == (2, 0, 1)
    with pytest.raises(MessageNotFound):
        q.ack_dead_letter(a, d.receipt)


def test_lowering_the_cap_drops_only_waiting_letters(make_queue):
    q = make_queue(max_redeliveries=0)
    a, b, c = (dead_letter(q, x) for x in "abc")
    held = q.dequeue_dead_letter()  # a
    q.configure(max_dead_letters=1)  # b and c wait: b is dropped, a is held and stays
    assert [x.message_id for x in q.dead_letters()] == [a, c]
    assert q.metrics().dead_letters_dropped_total == 1
    q.ack_dead_letter(a, held.receipt)
    assert q.dequeue_dead_letter().message_id == c


# ----- the held limit: workers hold at most max_dead_letters letters at once -----


def test_at_the_held_limit_a_dead_letter_take_returns_nothing_until_a_held_letter_is_acked(make_queue):
    q = make_queue(max_redeliveries=0, max_dead_letters=2)
    a, b = dead_letter(q, "a"), dead_letter(q, "b")
    held_a, held_b = q.dequeue_dead_letter(), q.dequeue_dead_letter()  # 2 held: the limit
    c = dead_letter(q, "c")
    assert q.dequeue_dead_letter() is None  # c waits, but nothing more is handed out
    m = q.metrics()
    assert (m.dead_letters, m.dead_letters_in_flight, m.dead_letters_dropped_total) == (3, 2, 0)
    q.ack_dead_letter(a, held_a.receipt)
    assert q.dequeue_dead_letter().message_id == c
    assert q.dequeue_dead_letter() is None  # b and c held: at the limit again
    q.ack_dead_letter(b, held_b.receipt)


def test_a_worker_that_takes_dead_letters_and_never_acks_holds_at_most_the_cap(make_queue):
    # Before the held limit, this worker held all 50 letters with a cap of 2 and nothing was dropped.
    q = make_queue(max_redeliveries=0, max_dead_letters=2)
    held = []
    for i in range(50):
        dead_letter(q, str(i))
        d = q.dequeue_dead_letter()
        if d is not None:
            held.append(d.message_id)
    assert len(held) == 2  # the first two; every later take found the limit
    m = q.metrics()
    assert (m.dead_letters, m.dead_letters_in_flight, m.dead_lettered_total, m.dead_letters_dropped_total) == (4, 2, 50, 46)
    assert len(q.dead_letters(limit=100)) == 4  # 2 held and 2 waiting: at most twice the cap


def test_lowering_the_cap_below_the_held_count_keeps_held_letters_and_hands_out_none_until_below_it(make_queue):
    q = make_queue(max_redeliveries=0)
    a, b, c, d = (dead_letter(q, x) for x in "abcd")
    held = [q.dequeue_dead_letter() for _ in range(3)]  # a, b and c held; d waits
    q.configure(max_dead_letters=1)  # 3 held, over the new cap: none is dropped or taken back
    assert [x.message_id for x in q.dead_letters()] == [a, b, c, d]
    for letter in held:
        assert q.dequeue_dead_letter() is None  # 3, then 2, then 1 held: none below the cap of 1
        q.ack_dead_letter(letter.message_id, letter.receipt)  # a held letter's ack still works
    assert q.dequeue_dead_letter().message_id == d  # 0 held: below the cap
    m = q.metrics()
    assert (m.dead_letters_dropped_total, m.dead_letters_consumed_total, m.dead_letters_in_flight) == (0, 3, 1)


def test_the_main_queue_is_not_affected_by_the_held_limit(make_queue):
    q = make_queue(max_redeliveries=0, max_dead_letters=1)
    dead_letter(q, "a")
    q.dequeue_dead_letter()  # 1 held: the limit
    dead_letter(q, "b")
    mid = q.enqueue("job")
    d = q.dequeue()
    assert d is not None and d.message_id == mid
    q.ack(mid, d.receipt)
    assert q.dequeue_dead_letter() is None
