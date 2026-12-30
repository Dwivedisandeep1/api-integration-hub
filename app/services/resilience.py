"""Resilience primitives: retry with backoff, sliding-window rate limiter, and webhook HMAC verification."""

from __future__ import annotations

import hashlib
import hmac
import time
from collections import defaultdict, deque
from typing import Callable, TypeVar

T = TypeVar("T")


class RateLimitExceeded(RuntimeError):
    pass


def run_with_retry(
    fn: Callable[[], T],
    *,
    max_attempts: int = 3,
    base_delay_seconds: float = 0.05,
    sleep_fn: Callable[[float], None] = time.sleep,
) -> tuple[T, int]:
    last_exc: Exception | None = None
    for attempt in range(1, max_attempts + 1):
        try:
            return fn(), attempt
        except Exception as exc:
            last_exc = exc
            if attempt < max_attempts:
                sleep_fn(base_delay_seconds * (2 ** (attempt - 1)))
    assert last_exc is not None
    raise last_exc


class SlidingWindowRateLimiter:
    def __init__(self, max_requests: int = 60, window_seconds: float = 60.0) -> None:
        self.max_requests = max_requests
        self.window_seconds = window_seconds
        self._buckets: dict[str, deque[float]] = defaultdict(deque)

    def check(self, key: str, now: float | None = None) -> None:
        ts = time.monotonic() if now is None else now
        bucket = self._buckets[key]
        cutoff = ts - self.window_seconds
        while bucket and bucket[0] <= cutoff:
            bucket.popleft()
        if len(bucket) >= self.max_requests:
            raise RateLimitExceeded(f"Rate limit exceeded for '{key}' ({self.max_requests}/{self.window_seconds}s).")
        bucket.append(ts)


def sign_webhook_payload(secret: str, raw_body: bytes) -> str:
    digest = hmac.new(secret.encode("utf-8"), raw_body, hashlib.sha256).hexdigest()
    return f"sha256={digest}"


def verify_webhook_signature(secret: str, raw_body: bytes, header_signature: str) -> bool:
    expected = sign_webhook_payload(secret, raw_body)
    return hmac.compare_digest(expected, header_signature.strip())
