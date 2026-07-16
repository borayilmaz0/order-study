"""
CONTROLLER / API — custom in-memory token-bucket rate limiter.

Each caller (keyed by client IP) gets a bucket of RATE_LIMIT_CAPACITY tokens
that refills at RATE_LIMIT_REFILL_PER_SEC. Every request spends one token; when
the bucket is empty the request is rejected with 429 + a Retry-After header.

This allows a short burst (up to capacity) and then throttles to the steady
refill rate — the classic token-bucket behaviour, hand-rolled (no library).

Concurrency note: allow() is fully synchronous (no await), so under FastAPI's
single event loop it runs atomically per request — no lock needed. State is
per-process and resets on restart (in-memory by design).
"""
import math
import time
from dataclasses import dataclass

from fastapi import HTTPException, Request

from config import RATE_LIMIT_CAPACITY, RATE_LIMIT_REFILL_PER_SEC


@dataclass
class _Bucket:
    tokens: float   # current tokens (fractional; refills continuously)
    last: float     # monotonic timestamp of the last refill


class TokenBucketLimiter:
    """Pure token-bucket logic; one bucket per key, kept in memory."""

    def __init__(self, capacity: int, refill_rate: float):
        self.capacity = capacity
        self.refill_rate = refill_rate
        self._buckets: dict[str, _Bucket] = {}

    def allow(self, key: str) -> tuple[bool, float]:
        """
        Try to spend one token for `key`.
        Returns (allowed, retry_after_seconds); retry_after is 0 when allowed.
        """
        now = time.monotonic()
        bucket = self._buckets.get(key)
        if bucket is None:
            # First time we see this key: start with a full bucket.
            self._buckets[key] = _Bucket(tokens=self.capacity - 1, last=now)
            return True, 0.0

        # Refill based on how much time passed since the last request.
        elapsed = now - bucket.last
        bucket.tokens = min(self.capacity, bucket.tokens + elapsed * self.refill_rate)
        bucket.last = now

        if bucket.tokens >= 1:
            bucket.tokens -= 1
            return True, 0.0

        # Empty: how long until one token is available again?
        retry_after = (1 - bucket.tokens) / self.refill_rate
        return False, retry_after


# One shared limiter instance for the whole service.
_limiter = TokenBucketLimiter(
    capacity=RATE_LIMIT_CAPACITY,
    refill_rate=RATE_LIMIT_REFILL_PER_SEC,
)


def _client_key(request: Request) -> str:
    """Identify the caller: first X-Forwarded-For hop, else the socket peer."""
    forwarded = request.headers.get("x-forwarded-for")
    if forwarded:
        return forwarded.split(",")[0].strip()
    return request.client.host if request.client else "unknown"


async def rate_limit(request: Request) -> None:
    """FastAPI dependency: raise 429 when the caller's bucket is empty."""
    allowed, retry_after = _limiter.allow(_client_key(request))
    if not allowed:
        raise HTTPException(
            status_code=429,
            detail="rate limit exceeded, slow down",
            headers={"Retry-After": str(math.ceil(retry_after))},
        )
