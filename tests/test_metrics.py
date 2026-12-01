"""Metric values and the Prometheus text output."""

import re

import pytest

from pqs import Queue, QueueConfig, QueueFull, QueueMetrics, QueueService
from pqs.metrics import WAIT_BUCKETS, Histogram, RateWindow, render_prometheus


def test_counts_by_priority_and_in_flight(make_queue):
    q = make_queue()
    for priority in ["HIGH", "HIGH", "MEDIUM", "LOW", "LOW", "LOW"]:
        q.enqueue("x", priority)
    q.dequeue()  # one HIGH goes in flight
    m = q.metrics()
    assert m.ready == {"HIGH": 1, "MEDIUM": 1, "LOW": 3}
    assert m.in_flight == 1
    assert m.enqueued_total == {"HIGH": 2, "MEDIUM": 1, "LOW": 3}


def test_oldest_age_counts_only_ready_messages(make_queue, clock):
    q = make_queue(visibility_timeout=30)
    assert q.metrics().oldest_ready_age_seconds == 0.0
    q.enqueue("old low", "LOW")
    clock.advance(5)
    q.enqueue("new high", "HIGH")
    clock.advance(5)
    assert q.metrics().oldest_ready_age_seconds == 10  # the LOW one, though HIGH is served first
    assert q.dequeue().payload == "new high"
    assert q.metrics().oldest_ready_age_seconds == 10
    assert q.dequeue().payload == "old low"
    assert q.metrics().oldest_ready_age_seconds == 0.0  # in flight does not count
    clock.advance(30)  # its lease runs out; it is back, aged from its first enqueue
    assert q.metrics().oldest_ready_age_seconds == 40


def test_oldest_age_skips_expired_messages(make_queue, clock):
    q = make_queue()
    q.enqueue("short-lived", ttl_seconds=3)
    clock.advance(1)
    q.enqueue("long-lived")
    clock.advance(4)
    m = q.metrics()
    assert (m.oldest_ready_age_seconds, m.ready["MEDIUM"], m.expired_total) == (4, 1, 1)


def test_throughput_over_the_last_minute(make_queue, clock):
    q = make_queue()
    for _ in range(60):  # 2 enqueues and 1 ack in each of the last 60 seconds
        clock.advance(1)
        q.enqueue("a")
        q.enqueue("b")
        d = q.dequeue()
        q.ack(d.message_id, d.receipt)
    m = q.metrics()
    assert (m.enqueue_rate_per_second, m.ack_rate_per_second) == (2.0, 1.0)
    clock.advance(60)
    m = q.metrics()
    assert (m.enqueue_rate_per_second, m.ack_rate_per_second) == (0.0, 0.0)


def test_rate_window_reuses_buckets_after_wrapping():
    w = RateWindow(window=3)
    w.add(10.2)
    w.add(10.9)
    w.add(11.0)
    assert w.rate(11.5) == 1.0  # 3 events / 3 s
    w.add(13.0)  # same bucket as second 10, which is now outside the window
    assert w.rate(13.0) == 2 / 3


SAMPLE = re.compile(r'^(?P<name>[a-z_]+)\{(?P<labels>[^}]*)\} (?P<value>-?[0-9.]+)$')


def test_prometheus_output_is_well_formed():
    svc = QueueService()
    svc.create_queue("emails")
    svc.create_queue("billing")
    svc.enqueue("emails", "hi", "HIGH")
    svc.enqueue("billing", "x", "LOW")
    text = svc.prometheus()
    assert text.endswith("\n")
    samples = {}
    for line in text.splitlines():
        if line.startswith("#"):
            assert re.match(r"^# (HELP|TYPE) pq_[a-z_]+ .+$", line), line
            continue
        match = SAMPLE.match(line)
        assert match, line
        samples[(match["name"], match["labels"])] = float(match["value"])
    assert samples[("pq_messages_ready", 'queue="emails",priority="HIGH"')] == 1
    assert samples[("pq_enqueued_total", 'queue="billing",priority="LOW"')] == 1
    assert samples[("pq_messages_in_flight", 'queue="billing"')] == 0
    assert "# TYPE pq_enqueued_total counter" in text
    assert "# TYPE pq_messages_ready gauge" in text


_LABEL = r'[a-zA-Z_][a-zA-Z0-9_]*="(?:[^"\\\n]|\\[\\"n])*"'  # name="value", with \\, \" and \n escapes
FULL_SAMPLE = re.compile(
    rf"^(?P<name>[a-zA-Z_:][a-zA-Z0-9_:]*)\{{(?P<labels>{_LABEL}(?:,{_LABEL})*)\}} "
    r"(?P<value>[-+]?(?:[0-9]+\.?[0-9]*|\.[0-9]+)(?:[eE][-+]?[0-9]+)?|[-+]?Inf|NaN)$"
)


def test_every_line_of_the_prometheus_output_is_well_formed(clock):
    # Two queues with ready, in-flight, acked and dead-lettered messages; one name needs escaping.
    queues = [Queue(name, QueueConfig(visibility_timeout=5, max_redeliveries=0), clock) for name in ["emails", 'odd "name"}\\']]
    for q in queues:
        q.enqueue("a", "HIGH")
        q.enqueue("b", "LOW")
        clock.advance(0.3)
        d = q.dequeue()
        q.ack(d.message_id, d.receipt)
        q.dequeue()  # never acked: dead-lettered when its lease runs out
        q.enqueue("c")
        clock.advance(5)
        q.dequeue_dead_letter()  # held by a dead-letter worker
    text = render_prometheus([q.metrics() for q in queues])
    helped, kinds = set(), {}
    buckets, counts = {}, {}  # by (histogram, labels without le)
    for line in text.splitlines():
        if line.startswith("# HELP "):
            helped.add(line.split()[2])
            continue
        if line.startswith("# TYPE "):
            _, _, name, kind = line.split()
            assert kind in ("counter", "gauge", "histogram"), line
            kinds[name] = kind
            continue
        match = FULL_SAMPLE.match(line)
        assert match, line
        name, labels = match["name"], match["labels"]
        metric = name
        for suffix in ("_bucket", "_sum", "_count"):
            if name.endswith(suffix) and kinds.get(name.removesuffix(suffix)) == "histogram":
                metric = name.removesuffix(suffix)
        assert metric in helped and metric in kinds, f"no # HELP and # TYPE before: {line}"
        if metric != name and name.endswith("_bucket"):
            series, le = labels.rsplit(",le=", 1)
            buckets.setdefault((metric, series), []).append((le, float(match["value"])))
        elif metric != name and name.endswith("_count"):
            counts[(metric, labels)] = float(match["value"])
    assert len(buckets) == 6  # 2 queues x 3 priorities
    for series, rows in buckets.items():
        values = [value for _, value in rows]
        assert values == sorted(values), f"buckets decrease: {series}"
        assert rows[-1] == ('"+Inf"', counts[series]), f"+Inf is not the count: {series}"


def test_prometheus_label_values_are_escaped():
    m = QueueMetrics(
        queue='we"ird\\name',
        ready={},
        in_flight=0,
        stored_bytes=0,
        dead_letters=0,
        dead_letters_in_flight=0,
        oldest_ready_age_seconds=0.0,
        enqueued_total={},
        acked_total={},
        redelivered_total={},
        dead_lettered_total=0,
        dead_letters_dropped_total=0,
        dead_letters_consumed_total=0,
        expired_total=0,
        rejected_total=0,
        enqueue_rate_per_second=0.0,
        ack_rate_per_second=0.0,
        wait_seconds={},
    )
    assert 'pq_messages_in_flight{queue="we\\"ird\\\\name"} 0' in render_prometheus([m])


def test_dead_letter_consumption_metrics(make_queue):
    q = make_queue(max_redeliveries=0)
    for payload in "abc":
        q.enqueue(payload)
        d = q.dequeue()
        q.nack(d.message_id, d.receipt)
    a = q.dequeue_dead_letter()
    q.ack_dead_letter(a.message_id, a.receipt)
    q.dequeue_dead_letter()  # b is held
    m = q.metrics()
    assert (m.dead_letters, m.dead_letters_in_flight, m.dead_letters_consumed_total, m.dead_lettered_total) == (2, 1, 1, 3)
    text = render_prometheus([m])
    assert "# TYPE pq_dead_letters_in_flight gauge" in text
    assert "# TYPE pq_dead_letters_consumed_total counter" in text
    assert 'pq_dead_letter_messages{queue="test"} 2' in text  # waiting and held
    assert 'pq_dead_letters_in_flight{queue="test"} 1' in text
    assert 'pq_dead_letters_consumed_total{queue="test"} 1' in text


def test_refused_enqueues_are_counted(make_queue):
    q = make_queue(max_messages=1)
    q.enqueue("a")
    for _ in range(3):
        with pytest.raises(QueueFull):
            q.enqueue("b")
    m = q.metrics()
    assert (m.rejected_total, sum(m.enqueued_total.values())) == (3, 1)
    text = render_prometheus([m])
    assert "# TYPE pq_enqueue_rejected_total counter" in text
    assert 'pq_enqueue_rejected_total{queue="test"} 3' in text


def test_stored_bytes_counts_ready_and_in_flight_payloads(make_queue):
    q = make_queue()
    q.enqueue("abc")
    q.enqueue("é")  # 2 bytes in UTF-8
    q.dequeue()  # in flight still counts
    m = q.metrics()
    assert m.stored_bytes == 5
    text = render_prometheus([m])
    assert "# TYPE pq_stored_bytes gauge" in text
    assert 'pq_stored_bytes{queue="test"} 5' in text


# ----- wait time: enqueue to first delivery -----


def test_histogram_buckets_are_cumulative_and_a_value_on_a_bound_counts_in_it():
    h = Histogram()
    for value in [0.0005, 0.001, 0.05, 0.07, 400]:
        h.observe(value)
    s = h.snapshot()
    assert s.bounds == WAIT_BUCKETS
    le = dict(zip([*s.bounds, "+Inf"], s.cumulative_counts))
    assert le == {0.001: 2, 0.005: 2, 0.01: 2, 0.05: 3, 0.1: 4, 0.5: 4, 1: 4, 5: 4, 10: 4, 60: 4, 300: 4, "+Inf": 5}
    assert (s.count, s.sum) == (5, pytest.approx(400.1215))


def test_wait_time_is_observed_at_the_first_delivery_only(make_queue, clock):
    clock.now = 0.0  # so the wait below is exactly 0.05 s, a bucket bound, with no rounding
    q = make_queue(visibility_timeout=10)
    q.enqueue("job", "HIGH")
    clock.now = 0.05
    q.dequeue()
    h = q.metrics().wait_seconds["HIGH"]
    le = dict(zip([*h.bounds, "+Inf"], h.cumulative_counts))
    assert (le[0.01], le[0.05], le["+Inf"], h.count, h.sum) == (0, 1, 1, 1, 0.05)
    clock.advance(10)  # the lease runs out
    assert q.dequeue().attempt == 2
    assert q.metrics().wait_seconds["HIGH"] == h  # the redelivery added no observation


def test_wait_time_is_kept_per_priority(make_queue, clock):
    clock.now = 0.0
    q = make_queue()
    q.enqueue("low", "LOW")
    clock.now = 2.0
    q.enqueue("high", "HIGH")
    clock.now = 2.5
    assert q.dequeue().payload == "high"  # waited 0.5 s
    assert q.dequeue().payload == "low"  # waited 2.5 s
    w = q.metrics().wait_seconds
    assert w["HIGH"].cumulative_counts == (0, 0, 0, 0, 0, 1, 1, 1, 1, 1, 1, 1)  # from le=0.5 up
    assert w["LOW"].cumulative_counts == (0, 0, 0, 0, 0, 0, 0, 1, 1, 1, 1, 1)  # from le=5 up
    assert (w["HIGH"].sum, w["LOW"].sum, w["MEDIUM"].count) == (0.5, 2.5, 0)


def test_prometheus_wait_histogram_lines(make_queue, clock):
    clock.now = 0.0
    q = make_queue()
    q.enqueue("x", "HIGH")
    clock.now = 2.0
    q.dequeue()
    lines = render_prometheus([q.metrics()]).splitlines()
    labels = 'queue="test",priority="HIGH"'
    expected = [f'pq_wait_seconds_bucket{{{labels},le="{le}"}} 0' for le in ["0.001", "0.005", "0.01", "0.05", "0.1", "0.5", "1"]]
    expected += [f'pq_wait_seconds_bucket{{{labels},le="{le}"}} 1' for le in ["5", "10", "60", "300", "+Inf"]]
    expected += [f"pq_wait_seconds_sum{{{labels}}} 2.0", f"pq_wait_seconds_count{{{labels}}} 1"]
    type_line = lines.index("# TYPE pq_wait_seconds histogram")
    assert lines[type_line + 1 : type_line + 1 + len(expected)] == expected  # HIGH is the first series
    assert 'pq_wait_seconds_count{queue="test",priority="LOW"} 0' in lines  # idle priorities are still listed


# ----- throughput as gauges -----


def test_prometheus_throughput_gauges(make_queue, clock):
    q = make_queue()
    for _ in range(120):  # all in one second: 120 events over a 60 s window is exactly 2.0 per second
        q.enqueue("x")
    for _ in range(60):
        d = q.dequeue()
        q.ack(d.message_id, d.receipt)
    text = render_prometheus([q.metrics()])
    assert "# TYPE pq_enqueue_rate_per_second gauge" in text
    assert "# TYPE pq_ack_rate_per_second gauge" in text
    assert 'pq_enqueue_rate_per_second{queue="test"} 2.0' in text
    assert 'pq_ack_rate_per_second{queue="test"} 1.0' in text
    clock.advance(59)  # the second they happened in is still inside the window
    assert 'pq_enqueue_rate_per_second{queue="test"} 2.0' in render_prometheus([q.metrics()])
    clock.advance(1)  # now it has dropped out
    text = render_prometheus([q.metrics()])
    assert 'pq_enqueue_rate_per_second{queue="test"} 0.0' in text
    assert 'pq_ack_rate_per_second{queue="test"} 0.0' in text
