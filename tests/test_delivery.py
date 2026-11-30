"""Visibility timeout, ack and nack rules, retries, the dead-letter store, TTL and input checks."""

import math

import pytest

from pqs import InvalidArgument, LeaseExpired, MessageNotFound, PayloadTooLarge, QueueConfig, QueueFull, StaleReceipt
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
