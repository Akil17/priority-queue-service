"""Metric values and the Prometheus text output."""

import re

import pytest

from pqs import QueueFull, QueueMetrics, QueueService
from pqs.metrics import RateWindow, render_prometheus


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
        q.ack(q.dequeue().message_id)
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


def test_prometheus_label_values_are_escaped():
    m = QueueMetrics(
        queue='we"ird\\name',
        ready={},
        in_flight=0,
        dead_letters=0,
        oldest_ready_age_seconds=0.0,
        enqueued_total={},
        acked_total={},
        redelivered_total={},
        dead_lettered_total=0,
        dead_letters_dropped_total=0,
        expired_total=0,
        rejected_total=0,
        enqueue_rate_per_second=0.0,
        ack_rate_per_second=0.0,
    )
    assert 'pq_messages_in_flight{queue="we\\"ird\\\\name"} 0' in render_prometheus([m])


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
