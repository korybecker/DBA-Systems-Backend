"""
backend/core/ratelimit.py

Lightweight in-memory fixed-window rate limiting (P1-7 anti-automation).

Implemented as FastAPI dependencies (not decorators) so direct handler
invocations in the test suite bypass limiting — only real HTTP requests are
throttled. State is per-process; appropriate for the single-worker
deployment. Windows slide by eviction of expired hits on each request.

Usage:
    from core.ratelimit import rate_limit

    @router.post("/login", dependencies=[Depends(rate_limit("login", 10, 60))])
    async def login(...): ...

or as a parameter: `_limited: None = Depends(rate_limit("login", 10, 60))`.
"""

from __future__ import annotations

import threading
import time
from collections import deque

from fastapi import HTTPException, Request, status

from core.errors import problem as create_problem_detail

# (name:key) -> deque of monotonic timestamps for hits inside the window
_buckets: dict[str, deque[float]] = {}
_lock = threading.Lock()


def _client_key(request: Request) -> str:
    return request.client.host if request.client else "unknown"


def rate_limit(name: str, max_hits: int, window_seconds: int = 60):
    """
    Build a dependency that allows at most `max_hits` requests per
    `window_seconds` per client IP for the named bucket. Exceeding the
    limit raises 429 in RFC 7807 form.
    """

    async def _enforce(request: Request) -> None:
        key = f"{name}:{_client_key(request)}"
        now = time.monotonic()
        cutoff = now - window_seconds

        with _lock:
            hits = _buckets.setdefault(key, deque())
            while hits and hits[0] <= cutoff:
                hits.popleft()

            if len(hits) >= max_hits:
                raise HTTPException(
                    status_code=status.HTTP_429_TOO_MANY_REQUESTS,
                    detail=create_problem_detail(
                        status_code=429,
                        error_type="https://dba-system.example.com/errors/rate-limited",
                        title="Too Many Requests",
                        detail="Rate limit exceeded. Please wait before retrying.",
                        instance=request.url.path,
                    ),
                    headers={"Retry-After": str(window_seconds)},
                )

            hits.append(now)

    return _enforce


def reset_rate_limits() -> None:
    """Clear all buckets (test isolation hook)."""
    with _lock:
        _buckets.clear()
