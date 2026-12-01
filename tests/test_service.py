"""Queue registry: creating, configuring and finding queues."""

import pytest

from pqs import InvalidArgument, QueueAlreadyExists, QueueNotFound, QueueService, TooManyQueues, service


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
        lambda s: s.ack("missing", "id", "receipt"),
        lambda s: s.nack("missing", "id", "receipt"),
        lambda s: s.metrics("missing"),
        lambda s: s.dead_letters("missing"),
        lambda s: s.dequeue_dead_letter("missing"),
        lambda s: s.ack_dead_letter("missing", "id", "receipt"),
        lambda s: s.nack_dead_letter("missing", "id", "receipt"),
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


def test_service_dead_letter_calls_reach_the_queue():
    svc = QueueService()
    svc.create_queue("jobs", max_redeliveries=0)
    mid = svc.enqueue("jobs", "payload")
    d = svc.dequeue("jobs")
    svc.nack("jobs", mid, d.receipt)
    letter = svc.dequeue_dead_letter("jobs")
    assert svc.nack_dead_letter("jobs", mid, letter.receipt) == "requeued"
    letter = svc.dequeue_dead_letter("jobs", wait_seconds=0.1)
    svc.ack_dead_letter("jobs", mid, letter.receipt)
    assert svc.metrics("jobs").dead_letters_consumed_total == 1


@pytest.mark.parametrize("settings", [{"name": "x"}, {"self": 1}])
def test_setting_names_that_clash_with_parameters_are_rejected_cleanly(settings):
    svc = QueueService()
    with pytest.raises(InvalidArgument):
        svc.create_queue("jobs", **settings)
    svc.create_queue("jobs")
    with pytest.raises(InvalidArgument):
        svc.configure_queue("jobs", **settings)


def test_the_cap_on_queues_is_1000():
    assert service.MAX_QUEUES == 1000


def test_creating_a_queue_past_the_cap_is_refused(monkeypatch):
    monkeypatch.setattr(service, "MAX_QUEUES", 2)  # a small cap, so the test does not create 1000 queues
    svc = QueueService()
    svc.create_queue("a")
    svc.create_queue("b")
    with pytest.raises(TooManyQueues):
        svc.create_queue("c")
    assert svc.list_queues() == ["a", "b"]


def test_a_name_that_already_exists_is_still_reported_as_a_duplicate_at_the_cap(monkeypatch):
    monkeypatch.setattr(service, "MAX_QUEUES", 1)
    svc = QueueService()
    svc.create_queue("a")
    with pytest.raises(QueueAlreadyExists):  # clients that create their queue on start-up rely on this
        svc.create_queue("a")


def test_bad_settings_at_the_cap_are_still_reported_as_invalid(monkeypatch):
    monkeypatch.setattr(service, "MAX_QUEUES", 1)
    svc = QueueService()
    svc.create_queue("a")
    with pytest.raises(InvalidArgument):
        svc.create_queue("b", visibility_timeout=-1)
