import logging
import time

from redis.exceptions import RedisError

logger = logging.getLogger("webhook_relay.ratelimit")


def check_rate_limit(redis_conn, key: str, limit: int, window_seconds: int) -> bool:
    """Fixed-window counter. Fails open so a Redis outage never drops webhooks."""
    if limit <= 0:
        return True
    if redis_conn is None:
        return True

    bucket = int(time.time() // window_seconds)
    redis_key = f"ratelimit:{key}:{bucket}"
    try:
        count = redis_conn.incr(redis_key)
        if count == 1:
            redis_conn.expire(redis_key, window_seconds + 1)
    except (RedisError, OSError, ValueError):
        logger.warning("rate_limit_unavailable", extra={"event": "rate_limit_unavailable"})
        return True

    return int(count) <= limit
