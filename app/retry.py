from datetime import datetime, timedelta, timezone
from typing import Optional

MAX_ATTEMPTS = 5

# Delay after a failed attempt, before the next attempt.
RETRY_DELAYS_SECONDS = {
    1: 60,
    2: 5 * 60,
    3: 30 * 60,
    4: 2 * 60 * 60,
}


def utcnow() -> datetime:
    return datetime.now(timezone.utc)


def calculate_next_retry(
    attempt_number: int, now: Optional[datetime] = None
) -> Optional[datetime]:
    """Return the next retry time, or None when the automatic budget is spent.

    Exactly five attempts are allowed per cycle (initial attempt included).
    """
    if not isinstance(attempt_number, int) or attempt_number < 1:
        raise ValueError("attempt_number must be a positive integer")
    if attempt_number >= MAX_ATTEMPTS:
        return None

    if now is None:
        now = utcnow()
    if now.tzinfo is None:
        raise ValueError("now must be timezone-aware")

    return now + timedelta(seconds=RETRY_DELAYS_SECONDS[attempt_number])
