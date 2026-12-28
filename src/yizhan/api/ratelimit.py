"""Fixed-window rate limits and daily quotas, counted in Redis (contracts section 11).

If Redis cannot be reached the request is allowed: accepting messages matters more than
strict limiting.
"""

import ipaddress
import logging

from fastapi import Request
from redis.asyncio import Redis
from redis.exceptions import RedisError

from yizhan.api.errors import ApiError
from yizhan.clock import utcnow
from yizhan.config import Network
from yizhan.db.models import Application

logger = logging.getLogger(__name__)

MINUTE, HOUR, DAY = 60, 3600, 86400


async def _count(redis: Redis, key: str, ttl: int) -> int | None:
    """Add one to a counter that expires with its window. None if Redis is unavailable."""
    try:
        count = await redis.incr(key)
        if count == 1:
            await redis.expire(key, ttl)
        return count
    except (RedisError, OSError):
        logger.warning("rate limiter unavailable; allowing the request", exc_info=True)
        return None


def _rejected(message: str, window: int, timestamp: int) -> ApiError:
    retry_after = window - timestamp % window  # seconds until the window ends
    return ApiError(429, "rate_limited", message, headers={"Retry-After": str(retry_after)})


async def limit_message(redis: Redis, application: Application, per_minute: int) -> None:
    now = utcnow()
    timestamp = int(now.timestamp())

    key = f"rl:msg:{application.id}:{timestamp // MINUTE}"
    count = await _count(redis, key, 2 * MINUTE)
    if count is None:
        return  # no point in asking a Redis that just failed for the quota as well
    if count > per_minute:
        raise _rejected("Too many messages this minute", MINUTE, timestamp)

    key = f"quota:msg:{application.id}:{now:%Y%m%d}"
    count = await _count(redis, key, 2 * DAY)
    if count is not None and count > application.daily_message_limit:
        raise _rejected("Daily message limit reached", DAY, timestamp)


def client_ip(request: Request, trusted_proxies: tuple[Network, ...]) -> str:
    """The direct peer, unless it is our own proxy: then whom the proxy says it serves.

    X-Forwarded-For is written by whoever sends the request, so it is only believed
    when the peer is a proxy we run.
    """
    peer = request.client.host if request.client else "unknown"
    try:
        address = ipaddress.ip_address(peer)
    except ValueError:
        return peer
    if not any(address in network for network in trusted_proxies):
        return peer
    forwarded = request.headers.get("x-forwarded-for", "").split(",")[0].strip()
    try:
        return str(ipaddress.ip_address(forwarded))
    except ValueError:
        return peer


async def limit_signup(
    redis: Redis, request: Request, per_hour: int, trusted_proxies: tuple[Network, ...]
) -> None:
    timestamp = int(utcnow().timestamp())
    key = f"rl:signup:{client_ip(request, trusted_proxies)}:{timestamp // HOUR}"
    count = await _count(redis, key, 2 * HOUR)
    if count is not None and count > per_hour:
        raise _rejected("Too many sign-ups from this address", HOUR, timestamp)
