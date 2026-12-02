import pytest

from pykv.store import KVStore


class FakeClock:
    """A clock the tests can move forward by hand, so TTL tests don't need sleep()."""

    def __init__(self, start: float = 1_000_000.0) -> None:
        self.now = start

    def __call__(self) -> float:
        return self.now

    def advance(self, seconds: float) -> None:
        self.now += seconds


@pytest.fixture
def clock() -> FakeClock:
    return FakeClock()


@pytest.fixture
def store(clock: FakeClock) -> KVStore:
    return KVStore(max_keys=100, clock=clock)
