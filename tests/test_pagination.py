import pytest
from pynamodb.pagination import RateLimiter


class MockTime():
    def __init__(self):
        self.current_time = 0.0

    def sleep(self, amount):
        self.current_time += amount

    def time(self):
        return self.current_time

    def increment_time(self, amount):
        self.current_time += amount


def test_rate_limiter_exceptions():
    with pytest.raises(ValueError):
        r = RateLimiter(0)

    with pytest.raises(ValueError):
        r = RateLimiter(-1)

    with pytest.raises(ValueError):
        r = RateLimiter(10)
        r.rate_limit = 0

    with pytest.raises(ValueError):
        r = RateLimiter(10)
        r.rate_limit = -1


def test_basic_rate_limiting():
    mock_time = MockTime()
    r = RateLimiter(0.1, mock_time)

    # 100 operations
    for i in range(0, 100):
        r.acquire()
        # Simulates an operation that takes 1 second
        mock_time.increment_time(1)
        r.consume(1)

    # Since the first acquire doesn't take time, thus we should be expecting (100-1) * 10 seconds = 990 delay
    # plus 1 for the last increment_time(1) operation
    assert mock_time.time() == 991.0


def test_basic_rate_limiting_small_increment():
    mock_time = MockTime()
    r = RateLimiter(0.1, mock_time)

    # 100 operations
    for i in range(0, 100):
        r.acquire()
        # Simulates an operation that takes 2 second
        mock_time.increment_time(2)
        r.consume(1)

    # Since the first acquire doesn't take time, thus we should be expecting (100-1) * 10 seconds = 990 delay
    # plus 2 for the last increment_time(2) operation
    assert mock_time.time() == 992.0


def test_basic_rate_limiting_large_increment():
    mock_time = MockTime()
    r = RateLimiter(0.1, mock_time)

    # 100 operations
    for i in range(0, 100):
        r.acquire()
        # Simulates an operation that takes 2 second
        mock_time.increment_time(11)
        r.consume(1)

    # The operation takes longer than the minimum wait, so rate limiting should have no effect
    assert mock_time.time() == 1100.0


class DualClock:
    """Elapsed time and adjustable calendar time are independent."""

    def __init__(self, origin: float = 0.0) -> None:
        self.elapsed = origin
        self.wall = 1700000000.0
        self.sleeps = []

    def monotonic(self) -> float:
        return self.elapsed

    def time(self) -> float:
        return self.wall

    def advance(self, seconds: float) -> None:
        self.elapsed += seconds
        self.wall += seconds

    def sleep(self, seconds: float) -> None:
        assert seconds >= 0
        self.sleeps.append(seconds)
        self.advance(seconds)


@pytest.mark.parametrize('clock_shift', [-3600, 3600])
@pytest.mark.parametrize('elapsed', [0.25, 2.0])
@pytest.mark.parametrize('units', [0, 1])
def test_rate_limiting_ignores_calendar_corrections(clock_shift: float, elapsed: float, units: int) -> None:
    clock = DualClock()
    limiter = RateLimiter(1, clock)
    limiter.acquire()
    limiter.consume(units)
    clock.advance(elapsed)
    clock.wall += clock_shift
    limiter.acquire()
    assert clock.sleeps == pytest.approx([0, max(0, units - elapsed)])


@pytest.mark.parametrize('origin', [-1000, 0, 1000])
def test_rate_limiter_does_not_assume_a_clock_epoch(origin: float) -> None:
    clock = DualClock(origin)
    limiter = RateLimiter(1, clock)
    limiter.acquire()
    limiter.consume(1)
    clock.advance(0.25)
    limiter.acquire()
    assert clock.sleeps == pytest.approx([0, 0.75])


def test_first_acquire_remains_free_with_preconsumed_units() -> None:
    clock = DualClock()
    limiter = RateLimiter(1, clock)
    limiter.consume(100)
    limiter.acquire()
    assert clock.sleeps == [0]


@pytest.mark.parametrize('rate', [1, 2, 4])
def test_clock_correction_preserves_runtime_rate_change(rate: float) -> None:
    clock = DualClock()
    limiter = RateLimiter(1, clock)
    limiter.acquire()
    limiter.consume(1)
    clock.advance(0.25)
    clock.wall += 3600
    limiter.rate_limit = rate
    limiter.acquire()
    assert clock.sleeps == pytest.approx([0, max(0, 1 / rate - 0.25)])


@pytest.mark.parametrize('clock_shift', [-3600, 3600])
def test_paginated_model_scan_uses_elapsed_time(clock_shift: float) -> None:
    from unittest.mock import patch

    from pynamodb.attributes import UnicodeAttribute
    from pynamodb.connection.base import Connection
    from pynamodb.models import Model

    class Row(Model):
        class Meta:
            table_name = 'clock-scan-fixture'
            region = 'us-east-1'
            host = 'http://127.0.0.1:9'
            aws_access_key_id = 'dummy'
            aws_secret_access_key = 'dummy'

        id = UnicodeAttribute(hash_key=True)

    pages = [
        {'Count': 1, 'ScannedCount': 1, 'Items': [{'id': {'S': 'first'}}],
         'LastEvaluatedKey': {'id': {'S': 'first'}},
         'ConsumedCapacity': {'CapacityUnits': 2}},
        {'Count': 1, 'ScannedCount': 1, 'Items': [{'id': {'S': 'second'}}],
         'ConsumedCapacity': {'CapacityUnits': 2}},
    ]
    clock = DualClock()
    with patch('pynamodb.pagination.time', clock), patch.object(
        Connection, 'dispatch', autospec=True, side_effect=pages
    ) as dispatch:
        rows = Row.scan(rate_limit=4, page_size=1)
        assert next(rows).id == 'first'
        clock.advance(0.25)
        clock.wall += clock_shift
        assert next(rows).id == 'second'
        with pytest.raises(StopIteration):
            next(rows)
        assert clock.sleeps == pytest.approx([0, 0.25])
        assert dispatch.call_count == 2
        request = dispatch.call_args[0][2]
        assert request['ReturnConsumedCapacity'] == 'TOTAL'
        assert request['ExclusiveStartKey'] == {'id': {'S': 'first'}}
