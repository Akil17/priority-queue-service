import pytest

from pqs import Queue, QueueConfig


class FakeClock:
    """A clock the test moves by hand, so timeouts are tested without sleeping."""

    def __init__(self, start: float = 1000.0) -> None:
        self.now = start
        self._jump = 0.0  # time that passes right after the next reading

    def __call__(self) -> float:
        reading = self.now
        self.now += self._jump
        self._jump = 0.0
        return reading

    def advance(self, seconds: float) -> None:
        self.now += seconds

    def pass_after_next_reading(self, seconds: float) -> None:
        """Make time move by `seconds` just after the next reading, as if the work that follows it were slow."""
        self._jump = seconds


@pytest.fixture
def clock() -> FakeClock:
    return FakeClock()


@pytest.fixture
def make_queue(clock):
    """Build a queue on the fake clock; its bookkeeping is checked when the test ends."""
    made: list[Queue] = []

    def make(**settings) -> Queue:
        q = Queue("test", QueueConfig(**settings), clock)
        made.append(q)
        return q

    yield make
    for q in made:
        q.check_invariants()
