"""Queue registry: creating, configuring and finding queues."""

import pytest

from pqs import InvalidArgument, QueueAlreadyExists, QueueNotFound, QueueService


def test_create_configure_and_list():
    svc = QueueService()
    config = svc.create_queue("jobs", visibility_timeout=12, max_redeliveries=1)
    assert (config.visibility_timeout, config.max_redeliveries) == (12, 1)
    svc.create_queue("alerts")
    assert svc.list_queues() == ["alerts", "jobs"]
    assert svc.configure_queue("jobs", max_redeliveries=4).max_redeliveries == 4
    assert svc.queue("jobs").config.visibility_timeout == 12


def test_duplicate_queue_is_rejected():
    svc = QueueService()
    svc.create_queue("jobs")
    with pytest.raises(QueueAlreadyExists):
        svc.create_queue("jobs")


@pytest.mark.parametrize("name", ["", "has space", "x" * 81, "slash/name", None])
def test_bad_queue_names_are_rejected(name):
    with pytest.raises(InvalidArgument):
        QueueService().create_queue(name)


@pytest.mark.parametrize("settings", [{"colour": "red"}, {"visibility_timeout": -1}, {"max_payload_bytes": 0}])
def test_bad_settings_are_rejected(settings):
    svc = QueueService()
    with pytest.raises(InvalidArgument):
        svc.create_queue("jobs", **settings)
    assert svc.list_queues() == []


@pytest.mark.parametrize(
    "call",
    [
        lambda s: s.enqueue("missing", "x"),
        lambda s: s.dequeue("missing"),
        lambda s: s.ack("missing", "id"),
        lambda s: s.nack("missing", "id"),
        lambda s: s.metrics("missing"),
        lambda s: s.dead_letters("missing"),
        lambda s: s.configure_queue("missing", visibility_timeout=1),
    ],
)
def test_unknown_queue_is_reported(call):
    with pytest.raises(QueueNotFound):
        call(QueueService())


def test_service_calls_reach_the_queue():
    svc = QueueService()
    svc.create_queue("jobs")
    mid = svc.enqueue("jobs", "payload", "HIGH")
    d = svc.dequeue("jobs")
    assert d.message_id == mid
    svc.ack("jobs", mid, d.receipt)
    assert svc.metrics("jobs").acked_total["HIGH"] == 1
    assert [m.queue for m in svc.all_metrics()] == ["jobs"]


@pytest.mark.parametrize("settings", [{"name": "x"}, {"self": 1}])
def test_setting_names_that_clash_with_parameters_are_rejected_cleanly(settings):
    svc = QueueService()
    with pytest.raises(InvalidArgument):
        svc.create_queue("jobs", **settings)
    svc.create_queue("jobs")
    with pytest.raises(InvalidArgument):
        svc.configure_queue("jobs", **settings)
