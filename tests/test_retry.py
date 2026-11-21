from datetime import datetime, timedelta, timezone

import pytest

from app.retry import MAX_ATTEMPTS, calculate_next_retry

NOW = datetime(2026, 1, 1, 12, 0, 0, tzinfo=timezone.utc)


@pytest.mark.parametrize(
    ("attempt_number", "expected_seconds"),
    [
        (1, 60),
        (2, 5 * 60),
        (3, 30 * 60),
        (4, 2 * 60 * 60),
    ],
)
def test_retry_backoff_schedule(attempt_number, expected_seconds):
    assert calculate_next_retry(attempt_number, NOW) == NOW + timedelta(
        seconds=expected_seconds
    )


def test_fifth_failure_is_dead_lettered():
    assert calculate_next_retry(5, NOW) is None


def test_no_sixth_retry_can_be_scheduled():
    assert calculate_next_retry(6, NOW) is None
    assert MAX_ATTEMPTS == 5


@pytest.mark.parametrize("attempt_number", [0, -1])
def test_invalid_attempt_number_is_rejected(attempt_number):
    with pytest.raises(ValueError):
        calculate_next_retry(attempt_number, NOW)


def test_naive_datetime_is_rejected():
    with pytest.raises(ValueError):
        calculate_next_retry(1, datetime(2026, 1, 1, 12, 0, 0))


def test_result_is_timezone_aware_utc_and_deterministic():
    first = calculate_next_retry(2, NOW)
    second = calculate_next_retry(2, NOW)
    assert first == second
    assert first.tzinfo is not None
    assert first.utcoffset() == timedelta(0)
