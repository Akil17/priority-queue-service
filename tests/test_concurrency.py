"""Many producers and consumers at once, on the real clock.

Every thread is joined with a time limit, so a deadlock or a lost wake-up fails the test
instead of hanging the run.
"""

import random
import threading
import time

import pytest

from pqs import LeaseExpired, MessageNotFound, Priority, Queue, QueueConfig, QueueFull

JOIN_LIMIT = 30.0  # seconds; far above the normal run time of each test


def run_all(targets):
    errors = []

    def guard(fn):
        def wrapped():
            try:
                fn()
            except BaseException as exc:  # reported in the main thread
                errors.append(exc)

        return wrapped

    threads = [threading.Thread(target=guard(t), daemon=True) for t in targets]
    for t in threads:
        t.start()
    deadline = time.monotonic() + JOIN_LIMIT
    for t in threads:
        t.join(max(0.0, deadline - time.monotonic()))
    assert not any(t.is_alive() for t in threads), "threads still running: deadlock or lost wake-up"
    if errors:
        raise errors[0]


def test_concurrent_producers_and_consumers_deliver_each_message_exactly_once():
    # The lease (60 s) is far longer than the test, so no message may come back: exactly once here.
    q = Queue("jobs", QueueConfig(visibility_timeout=60))
    producers, per_producer, consumers = 8, 2000, 8
    total = producers * per_producer
    enqueued, delivered = [], []
    lock = threading.Lock()

    def produce(p):
        mine = [q.enqueue(f"{p}-{i}", random.choice(list(Priority))) for i in range(per_producer)]
        with lock:
            enqueued.extend(mine)

    def consume():
        while True:
            with lock:
                if len(delivered) >= total:
                    return
            d = q.dequeue(wait_seconds=0.1)
            if d is None:
                continue
            q.ack(d.message_id, d.receipt)
            with lock:
                delivered.append(d.message_id)

    run_all([lambda p=p: produce(p) for p in range(producers)] + [consume] * consumers)
    assert len(delivered) == len(set(delivered)) == total
    assert set(delivered) == set(enqueued)
    m = q.metrics()
    assert (sum(m.ready.values()), m.in_flight, sum(m.acked_total.values())) == (0, 0, total)
    q.check_invariants()


def test_each_consumer_sees_priority_then_fifo_order():
    # Filled first, then drained by 8 consumers at once. Each consumer's own sequence must be
    # in (priority, arrival) order, because whatever it got later was already waiting earlier.
    q = Queue("jobs", QueueConfig(visibility_timeout=60))
    rng = random.Random(7)
    for i in range(6000):
        q.enqueue(str(i), rng.choice(list(Priority)))
    seen = [[] for _ in range(8)]

    def consume(k):
        while (d := q.dequeue()) is not None:
            seen[k].append((d.priority, int(d.payload)))
            q.ack(d.message_id, d.receipt)

    run_all([lambda k=k: consume(k) for k in range(8)])
    assert sum(map(len, seen)) == 6000
    for got in seen:
        assert got == sorted(got)


def test_crashing_consumers_never_lose_or_double_settle_a_message():
    # Consumers drop 20% of deliveries (a crash) and nack 10%. With 50 ms leases, messages are
    # redelivered while others are still working. Exactly-once is impossible here; what must hold
    # is that every message ends acked or dead-lettered, never both, and the totals add up.
    q = Queue("jobs", QueueConfig(visibility_timeout=0.05, max_redeliveries=3))
    total = 2000
    acked, ids = [], []
    lock = threading.Lock()
    done = threading.Event()

    def produce(p):
        mine = [q.enqueue(f"{p}-{i}", random.choice(list(Priority))) for i in range(total // 4)]
        with lock:
            ids.extend(mine)

    def consume(seed):
        rng = random.Random(seed)
        while not done.is_set():
            d = q.dequeue(wait_seconds=0.05)
            if d is None:
                continue
            roll = rng.random()
            if roll < 0.2:
                continue  # crash: never ack; the lease will run out
            try:
                if roll < 0.3:
                    q.nack(d.message_id, d.receipt)
                else:
                    q.ack(d.message_id, d.receipt)
                    with lock:
                        acked.append(d.message_id)
            except LeaseExpired:
                pass  # this consumer was too slow; the message is another consumer's now

    def watch():
        # Reads metrics and checks the bookkeeping while everything else runs.
        give_up = time.monotonic() + JOIN_LIMIT - 5
        while time.monotonic() < give_up:
            q.check_invariants()
            m = q.metrics()
            if sum(m.acked_total.values()) + m.dead_lettered_total == total:
                break
            time.sleep(0.01)
        done.set()

    run_all([lambda p=p: produce(p) for p in range(4)] + [lambda s=s: consume(s) for s in range(6)] + [watch])
    dead = {d.message_id for d in q.dead_letters(limit=total)}
    assert len(acked) == len(set(acked)), "a message was acked twice"
    assert not dead & set(acked), "a message was both acked and dead-lettered"
    assert dead | set(acked) == set(ids), "a message was lost"
    assert all(d.attempts == 4 for d in q.dead_letters(limit=total))
    m = q.metrics()
    assert (sum(m.ready.values()), m.in_flight, m.dead_lettered_total) == (0, 0, len(dead))
    q.check_invariants()


def test_changing_settings_while_everything_runs_never_loses_or_double_settles_a_message():
    # The crash test above, while one thread keeps changing the lease length, the retry limit and both
    # size limits, and another reads metrics and dead letters and checks the bookkeeping throughout.
    q = Queue("jobs", QueueConfig(visibility_timeout=0.05, max_redeliveries=3))
    total = 1000
    acked, ids = [], []
    lock = threading.Lock()
    done = threading.Event()

    def produce(p):
        for i in range(total // 4):
            while not done.is_set():
                try:
                    message_id = q.enqueue(f"{p}-{i}", random.choice(list(Priority)))
                except QueueFull:  # a lowered limit; consumers make room
                    time.sleep(0.001)
                    continue
                with lock:
                    ids.append(message_id)
                break

    def consume(seed):
        rng = random.Random(seed)
        while not done.is_set():
            d = q.dequeue(wait_seconds=0.05)
            if d is None:
                continue
            roll = rng.random()
            if roll < 0.2:
                continue  # crash: never ack; the lease will run out
            try:
                if roll < 0.3:
                    q.nack(d.message_id, d.receipt)
                else:
                    q.ack(d.message_id, d.receipt)
                    with lock:
                        acked.append(d.message_id)
            except LeaseExpired:
                pass  # this consumer was too slow; the message is another consumer's now

    def reconfigure():
        rng = random.Random(1)
        while not done.is_set():
            q.configure(
                visibility_timeout=rng.choice([0.02, 0.05, 0.1]),
                max_redeliveries=rng.choice([1, 2, 3]),
                max_messages=rng.choice([20, 100, 10**6]),
                max_bytes=rng.choice([60, 300, 10**9]),  # payloads are 3 to 5 bytes
            )
            time.sleep(0.005)

    def watch():
        give_up = time.monotonic() + JOIN_LIMIT - 5
        while time.monotonic() < give_up:
            q.check_invariants()
            q.dead_letters(limit=total)
            m = q.metrics()
            if sum(m.acked_total.values()) + m.dead_lettered_total == total:
                break
            time.sleep(0.01)
        done.set()

    run_all([lambda p=p: produce(p) for p in range(4)] + [lambda s=s: consume(s) for s in range(6)] + [reconfigure, watch])
    dead = {d.message_id for d in q.dead_letters(limit=total)}
    assert len(ids) == total, "a producer gave up"
    assert len(acked) == len(set(acked)), "a message was acked twice"
    assert not dead & set(acked), "a message was both acked and dead-lettered"
    assert dead | set(acked) == set(ids), "a message was lost"
    m = q.metrics()
    assert (sum(m.ready.values()), m.in_flight, m.stored_bytes, m.dead_lettered_total) == (0, 0, 0, len(dead))
    q.check_invariants()


def test_waiting_consumer_wakes_when_a_message_arrives():
    q = Queue("jobs")
    got = []

    def consume():
        start = time.monotonic()
        d = q.dequeue(wait_seconds=5)
        got.append((d.payload, time.monotonic() - start))

    def produce():
        time.sleep(0.1)
        q.enqueue("hello")

    run_all([consume, produce])
    payload, waited = got[0]
    assert payload == "hello" and 0.05 < waited < 3.0  # a lost wake-up sleeps the whole 5 s


def test_waiting_dequeue_gives_up_after_its_wait():
    q = Queue("jobs")
    start = time.monotonic()
    assert q.dequeue(wait_seconds=0.2) is None
    assert 0.19 < time.monotonic() - start < 1.0


def test_waiting_consumer_wakes_when_a_lease_runs_out():
    # No background thread exists, so the waiter itself must wake at the lease deadline.
    q = Queue("jobs", QueueConfig(visibility_timeout=0.2))
    q.enqueue("job")
    first = q.dequeue()
    start = time.monotonic()
    again = q.dequeue(wait_seconds=5)
    assert (again.message_id, again.attempt) == (first.message_id, 2)
    assert 0.15 < time.monotonic() - start < 3.0  # without the cap it sleeps the whole 5 s


def test_every_waiter_gets_a_message_no_lost_wakeups():
    q = Queue("jobs")
    got = []
    lock = threading.Lock()

    def consume():
        d = q.dequeue(wait_seconds=5)
        with lock:
            got.append(d)

    def produce():
        time.sleep(0.1)
        for i in range(5):
            q.enqueue(str(i))

    start = time.monotonic()
    run_all([consume] * 5 + [produce])
    assert sorted(d.payload for d in got) == ["0", "1", "2", "3", "4"]
    assert time.monotonic() - start < 3.0  # a lost wake-up sleeps the whole 5 s


def test_a_waiting_dequeue_does_not_block_other_calls():
    q = Queue("jobs")
    waiter = threading.Thread(target=lambda: q.dequeue(wait_seconds=2), daemon=True)
    waiter.start()
    time.sleep(0.05)
    start = time.monotonic()
    q.enqueue("x")  # takes the same lock the waiter is sleeping on
    q.metrics()
    assert time.monotonic() - start < 1.0  # blocked by the waiter would take about 2 s
    waiter.join(JOIN_LIMIT)
    assert not waiter.is_alive()


def test_second_waiter_gets_the_redelivery_when_the_lease_runs_out():
    # Found in review: both waiters slept before any lease existed, so the second one used to
    # sleep its whole wait (5 s) instead of waking when the first consumer's lease ran out.
    q = Queue("jobs", QueueConfig(visibility_timeout=0.3))
    got = []
    lock = threading.Lock()

    def consume():
        d = q.dequeue(wait_seconds=5)  # takes one message and never acks it
        with lock:
            got.append((time.monotonic(), d.attempt))

    def produce():
        time.sleep(0.1)
        q.enqueue("job")

    run_all([consume, consume, produce])
    (t1, a1), (t2, a2) = sorted(got)
    assert (a1, a2) == (1, 2)
    assert 0.25 < t2 - t1 < 3.0  # the bug made it about 4.9 s


def test_a_waiter_that_gives_up_early_does_not_hide_the_lease_deadline_from_the_others():
    # Found in review: a new lease woke only one waiter to learn its deadline. If that waiter's own
    # wait ended first, it left, and the third waiter slept its whole 5 s instead of waking at the
    # deadline (0.5 s after the first delivery). Starts are spread out so they wait in this order.
    q = Queue("jobs", QueueConfig(visibility_timeout=0.5))
    got = []
    lock = threading.Lock()

    def consume(start_after, wait):
        time.sleep(start_after)
        d = q.dequeue(wait_seconds=wait)
        with lock:
            got.append((time.monotonic(), d and d.attempt))

    def produce():
        time.sleep(0.3)
        q.enqueue("job")

    # Takes the message and never acks it; gives up at about 0.6 s; would sleep until about 5.2 s.
    run_all([lambda: consume(0, 5), lambda: consume(0.1, 0.5), lambda: consume(0.2, 5), produce])
    # If the starts run late and another waiter takes the message first, a third delivery may follow; it doesn't matter.
    when = {attempt: t for t, attempt in got if attempt is not None}
    assert {1, 2} <= set(when)
    assert 0.4 < when[2] - when[1] < 3.0  # the bug made it about 4.9 s


# ----- dead-letter workers: their own wake-up channel, the same lease rules -----


def make_dead_letter(q, payload="job"):
    """Enqueue, take and nack one message on a queue with max_redeliveries=0, so it is dead-lettered now."""
    mid = q.enqueue(payload)
    d = q.dequeue()
    assert q.nack(d.message_id, d.receipt) == "dead_lettered"
    return mid


def test_a_dead_letter_worker_wakes_when_a_main_lease_running_out_makes_a_dead_letter():
    # The worker waits with no lease anywhere, so it can't know a deadline. A main consumer then takes
    # a message and never acks it; its lease is the new earliest deadline and must wake the worker too.
    q = Queue("jobs", QueueConfig(visibility_timeout=0.3, max_redeliveries=0))
    got = []

    def work():
        start = time.monotonic()
        d = q.dequeue_dead_letter(wait_seconds=5)
        got.append((d, time.monotonic() - start))

    worker = threading.Thread(target=work, daemon=True)
    worker.start()
    time.sleep(0.1)
    q.enqueue("job")
    taken = q.dequeue()  # never acked
    worker.join(JOIN_LIMIT)
    d, waited = got[0]
    assert (d.message_id, d.reason) == (taken.message_id, "timeout")
    assert 0.3 < waited < 3.0  # without the wake-up it sleeps the whole 5 s


def test_a_dead_letter_worker_wakes_when_a_nack_dead_letters_a_message():
    q = Queue("jobs", QueueConfig(visibility_timeout=60, max_redeliveries=0))
    got = []

    def work():
        start = time.monotonic()
        d = q.dequeue_dead_letter(wait_seconds=5)
        got.append((d.payload, time.monotonic() - start))

    def fail():
        time.sleep(0.1)
        make_dead_letter(q, "poison")

    run_all([work, fail])
    payload, waited = got[0]
    assert payload == "poison" and 0.05 < waited < 3.0


def test_a_waiting_dead_letter_worker_gets_a_letter_another_worker_nacks():
    q = Queue("jobs", QueueConfig(visibility_timeout=60, max_redeliveries=0))  # the lease is far away: only the nack can wake
    mid = make_dead_letter(q)
    first = q.dequeue_dead_letter()
    got = []

    def work():
        start = time.monotonic()
        d = q.dequeue_dead_letter(wait_seconds=5)
        got.append((d.message_id, time.monotonic() - start))

    def give_back():
        time.sleep(0.1)
        q.nack_dead_letter(mid, first.receipt)

    run_all([work, give_back])
    message_id, waited = got[0]
    assert message_id == mid and 0.05 < waited < 3.0


def test_second_dead_letter_worker_gets_the_letter_when_the_first_ones_lease_runs_out():
    q = Queue("jobs", QueueConfig(visibility_timeout=0.3, max_redeliveries=0))
    got = []
    lock = threading.Lock()

    def work():
        d = q.dequeue_dead_letter(wait_seconds=5)  # takes the letter and never acks it
        with lock:
            got.append(time.monotonic())

    def fail():
        time.sleep(0.1)
        q.enqueue("job")
        d = q.dequeue()
        q.nack(d.message_id, d.receipt)

    run_all([work, work, fail])
    t1, t2 = sorted(got)
    assert 0.25 < t2 - t1 < 3.0  # both slept before any lease existed; the second must wake at the deadline


def test_a_main_waiter_is_not_starved_of_its_wake_up_by_a_dead_letter_worker():
    # The dead-letter worker starts waiting first. On a shared condition, the enqueue's single notify()
    # would wake it (first in line), it would find nothing in its line and sleep again, and the main
    # consumer would sleep its whole wait.
    q = Queue("jobs")
    got = []

    def work():
        q.dequeue_dead_letter(wait_seconds=2)

    def consume():
        time.sleep(0.1)
        start = time.monotonic()
        d = q.dequeue(wait_seconds=5)
        got.append((d.payload, time.monotonic() - start))

    def produce():
        time.sleep(0.3)
        q.enqueue("hello")

    run_all([work, consume, produce])
    payload, waited = got[0]
    assert payload == "hello" and waited < 1.5  # a swallowed wake-up sleeps the whole 5 s


@pytest.mark.parametrize("max_dead_letters", [10_000, 2], ids=["nothing-dropped", "small-cap"])
def test_every_message_is_acked_once_from_the_main_queue_or_from_the_dead_letter_line(max_dead_letters):
    # Main consumers crash (20%) and nack (10%) under 50 ms leases with one redelivery, so many messages
    # are dead-lettered. Dead-letter workers crash and nack too, under the same short leases. With the high
    # cap nothing is dropped, so every message must be acked exactly once, on one side. With a cap of 2,
    # 3 workers compete for 2 held places and waiting letters are dropped: every message must be acked
    # once or dropped once, and workers never hold more than 2.
    q = Queue("jobs", QueueConfig(visibility_timeout=0.05, max_redeliveries=1, max_dead_letters=max_dead_letters))
    total = 1000
    ids, acked, consumed = [], [], []
    lock = threading.Lock()
    done = threading.Event()

    def produce(p):
        mine = [q.enqueue(f"{p}-{i}", random.choice(list(Priority))) for i in range(total // 4)]
        with lock:
            ids.extend(mine)

    def worker(seed, take, ack, nack, into):
        rng = random.Random(seed)
        while not done.is_set():
            d = take(wait_seconds=0.05)
            if d is None:
                continue
            roll = rng.random()
            if roll < 0.2:
                continue  # crash: never ack; the lease will run out
            try:
                if roll < 0.3:
                    nack(d.message_id, d.receipt)
                else:
                    ack(d.message_id, d.receipt)
                    with lock:
                        into.append(d.message_id)
            except LeaseExpired:
                pass  # too slow: the message is back in its line, or someone else holds it

    def watch():
        give_up = time.monotonic() + JOIN_LIMIT - 5
        while time.monotonic() < give_up:
            q.check_invariants()
            q.dead_letters(limit=total)
            m = q.metrics()
            assert m.dead_letters_in_flight <= max_dead_letters, "workers hold more letters than the cap"
            if sum(m.acked_total.values()) + m.dead_letters_consumed_total + m.dead_letters_dropped_total == total:
                break
            time.sleep(0.01)
        done.set()

    main = [lambda s=s: worker(s, q.dequeue, q.ack, q.nack, acked) for s in range(4)]
    dead = [lambda s=s: worker(100 + s, q.dequeue_dead_letter, q.ack_dead_letter, q.nack_dead_letter, consumed) for s in range(3)]
    run_all([lambda p=p: produce(p) for p in range(4)] + main + dead + [watch])
    assert len(acked) == len(set(acked)) and len(consumed) == len(set(consumed)), "a message was acked twice"
    assert not set(acked) & set(consumed), "a message was acked from both lines"
    m = q.metrics()
    dropped = m.dead_letters_dropped_total
    assert set(acked) | set(consumed) <= set(ids) and len(acked) + len(consumed) + dropped == len(ids), "a message was lost"
    assert (sum(m.ready.values()), m.in_flight, m.dead_letters, m.dead_letters_in_flight) == (0, 0, 0, 0)
    assert (m.dead_lettered_total, m.dead_letters_consumed_total) == (len(consumed) + dropped, len(consumed))
    if max_dead_letters == 10_000:
        assert dropped == 0 and set(acked) | set(consumed) == set(ids)
    assert consumed, "no message reached the dead-letter line, so the test checked nothing there"
    q.check_invariants()


# ----- the held limit: a worker blocked by it wakes as soon as a letter can be taken -----
# The lease is long (30 s), so the waiter's own wake-up at the earliest lease deadline can't hide a missing notify.


def held_limit_queue():
    """A queue with a cap of 1: dead letter A is held, dead letter B waits, so a dead-letter take finds the limit."""
    q = Queue("jobs", QueueConfig(visibility_timeout=30, max_redeliveries=0, max_dead_letters=1))
    a = make_dead_letter(q, "a")
    held = q.dequeue_dead_letter()
    b = make_dead_letter(q, "b")
    assert held.message_id == a and q.dequeue_dead_letter() is None
    return q, held, b


def wait_for_a_letter_while(q, trigger):
    """Start a dead-letter waiter (5 s wait), run trigger once it sleeps, and return (letter, seconds from trigger to letter)."""
    got = []

    def work():
        d = q.dequeue_dead_letter(wait_seconds=5)
        got.append((d, time.monotonic()))

    worker = threading.Thread(target=work, daemon=True)
    worker.start()
    time.sleep(0.2)  # the waiter is asleep at the limit by now
    assert not got, "the waiter took a letter at the held limit"
    triggered_at = time.monotonic()
    trigger()
    worker.join(JOIN_LIMIT)
    assert not worker.is_alive()
    d, at = got[0]
    return d, at - triggered_at


def test_a_worker_waiting_at_the_held_limit_wakes_when_a_held_letter_is_acked():
    q, held, b = held_limit_queue()
    d, waited = wait_for_a_letter_while(q, lambda: q.ack_dead_letter(held.message_id, held.receipt))
    assert d is not None and d.message_id == b
    assert waited < 1.0  # a missing wake-up sleeps the whole 5 s and gets nothing
    q.check_invariants()


def test_a_worker_waiting_at_the_held_limit_wakes_when_a_returning_letter_is_dropped():
    # A comes back to a line that is full with B, and A is the oldest waiting letter, so A is dropped.
    # Nothing new waits, but one fewer is held, so the waiter may now take B.
    q, held, b = held_limit_queue()
    outcome = []
    d, waited = wait_for_a_letter_while(q, lambda: outcome.append(q.nack_dead_letter(held.message_id, held.receipt)))
    assert outcome == ["dropped"]
    assert d is not None and d.message_id == b
    assert waited < 1.0  # a missing wake-up sleeps the whole 5 s and gets nothing
    m = q.metrics()
    assert (m.dead_letters, m.dead_letters_in_flight, m.dead_letters_dropped_total) == (1, 1, 1)  # only B is held
    with pytest.raises(MessageNotFound):  # A is gone, and its old receipt holds nothing
        q.ack_dead_letter(held.message_id, held.receipt)
    q.check_invariants()


def test_a_worker_waiting_at_the_held_limit_wakes_when_the_cap_is_raised():
    q, _, b = held_limit_queue()
    d, waited = wait_for_a_letter_while(q, lambda: q.configure(max_dead_letters=2))
    assert d is not None and d.message_id == b
    assert waited < 1.0  # a missing wake-up sleeps the whole 5 s and gets nothing
    q.check_invariants()
