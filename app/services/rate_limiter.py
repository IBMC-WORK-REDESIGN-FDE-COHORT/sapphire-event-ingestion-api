"""
Redis-backed token-bucket rate limiter for body temperature ingestion.
TEST123PUB-28

Limits:
  - Per device:  TEMP_RATE_LIMIT_PER_DEVICE  (default 60 / min)
  - Per user:    TEMP_RATE_LIMIT_PER_USER    (default 300 / min)

Returns HTTP 429 + Retry-After on breach.
"""
from __future__ import annotations

import time
from typing import Optional

import redis.asyncio as aioredis
from fastapi import HTTPException

from app.config import settings
from app.core.logging import get_logger

logger = get_logger(__name__)

_redis: Optional[aioredis.Redis] = None

WINDOW_SECONDS = 60  # 1-minute sliding window


def _get_redis() -> aioredis.Redis:
    global _redis
    if _redis is None:
        _redis = aioredis.from_url(
            settings.REDIS_URL,
            max_connections=settings.REDIS_MAX_CONNECTIONS,
            decode_responses=True,
        )
    return _redis


async def _check_limit(key: str, limit: int) -> int:
    """
    Increment the counter for `key` in a 1-minute sliding window.
    Returns the current count after increment.
    Raises HTTPException(429) when over limit.
    """
    r = _get_redis()
    pipe = r.pipeline()
    now_ts = int(time.time())
    window_key = f"{key}:{now_ts // WINDOW_SECONDS}"
    pipe.incr(window_key)
    pipe.expire(window_key, WINDOW_SECONDS * 2)  # keep for 2 windows for safety
    results = await pipe.execute()
    count: int = results[0]
    if count > limit:
        retry_after = WINDOW_SECONDS - (now_ts % WINDOW_SECONDS)
        raise HTTPException(
            status_code=429,
            detail={
                "code": "RATE_LIMIT_EXCEEDED",
                "message": f"Rate limit of {limit} requests/minute exceeded",
                "retryAfter": retry_after,
            },
            headers={"Retry-After": str(retry_after)},
        )
    return count


async def check_rate_limits(user_id: str, device_id: str) -> None:
    """
    Enforce per-device and per-user rate limits for body temperature ingestion.
    Raises HTTPException(429) with Retry-After header if either limit is breached.
    """
    per_device_limit = int(getattr(settings, "TEMP_RATE_LIMIT_PER_DEVICE", 60))
    per_user_limit = int(getattr(settings, "TEMP_RATE_LIMIT_PER_USER", 300))

    device_key = f"rl:body_temp:device:{device_id}"
    user_key = f"rl:body_temp:user:{user_id}"

    await _check_limit(device_key, per_device_limit)
    await _check_limit(user_key, per_user_limit)

    logger.debug(
        "Rate limit check passed",
        extra={"user_id": user_id, "device_id": device_id},
    )


# Made with Bob
