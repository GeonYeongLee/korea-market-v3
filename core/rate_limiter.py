"""
Token Bucket Rate Limiter
Ensures KIS Open API rate limits (20 req/s max) and sub-second burst windows are never breached.
"""

from __future__ import annotations

import asyncio
import threading
import time
from collections import deque

# KIS Open API condition-search & pacing policy constants
KIS_PSEARCH_MAX_TPS: float = 1.0  # HHKST03900400 condition-search per-TR limit
ORDER_TPS_RESERVE_RATIO: float = 0.30  # Reserve 30% of REST TPS strictly for live orders/cancels
POLL_SAFETY_FACTOR: float = 1.05  # 5% pacing safety margin


def compute_condition_poll_min_cycle_sec(
    limiter_rate: float,
    calls_in_cycle: int = 1,
    psearch_max_tps: float = KIS_PSEARCH_MAX_TPS,
    order_reserve_ratio: float = ORDER_TPS_RESERVE_RATIO,
    safety_factor: float = POLL_SAFETY_FACTOR,
) -> float:
    """Computes minimum condition-search poll cycle (seconds) from KIS API TPS limits."""
    usable_tps = max(0.5, float(limiter_rate) * max(0.1, 1.0 - float(order_reserve_ratio)))
    psearch_floor = float(safety_factor) / max(0.1, float(psearch_max_tps))
    budget_floor = (max(1, int(calls_in_cycle)) / usable_tps) * float(safety_factor)
    return max(psearch_floor, budget_floor)


class RateLimiter:
    """
    Thread-safe and Async-safe Token Bucket Rate Limiter with optional minimum inter-request spacing.
    Uses a single `threading.Lock` for O(1) atomic accounting across both worker threads and event loops.
    """

    def __init__(
        self,
        rate: float = 14.0,
        capacity: float | None = None,
        min_interval_sec: float = 0.0,
        min_post_response_sec: float = 0.0,
        window_max_calls: int = 0,
        window_sec: float = 1.05,
    ) -> None:
        self.rate = max(1e-6, float(rate))
        self.capacity = max(1e-6, float(capacity if capacity is not None else self.rate))
        self.min_interval_sec = max(0.0, float(min_interval_sec))
        self.min_post_response_sec = max(0.0, float(min_post_response_sec))
        self.window_max_calls = max(0, int(window_max_calls))
        self.window_sec = max(0.1, float(window_sec))
        self.tokens = self.capacity
        self.last_update = time.monotonic()
        self._last_acquire: float = 0.0
        self._last_complete: float = 0.0
        self._cooldown_until: float = 0.0
        self._recent_timestamps: deque[float] = deque()
        self.acquire_count: int = 0
        self._lock = threading.Lock()

    def _add_tokens(self, now: float) -> None:
        elapsed = max(0.0, now - self.last_update)
        self.last_update = now
        self.tokens = min(self.capacity, self.tokens + elapsed * self.rate)

    def _try_acquire(self, tokens: float) -> float:
        """Atomically acquires tokens if ready; otherwise returns required sleep duration in seconds."""
        effective_tokens = max(0.0, min(float(tokens), self.capacity))
        with self._lock:
            now = time.monotonic()
            self._add_tokens(now)
            while self._recent_timestamps and (now - self._recent_timestamps[0]) >= self.window_sec:
                self._recent_timestamps.popleft()
            spacing_wait = 0.0
            if self.min_interval_sec > 0.0 and self._last_acquire > 0.0:
                spacing_wait = (self._last_acquire + self.min_interval_sec) - now
            post_wait = 0.0
            if self.min_post_response_sec > 0.0 and self._last_complete > 0.0:
                post_wait = (self._last_complete + self.min_post_response_sec) - now
            window_wait = 0.0
            if self.window_max_calls > 0 and len(self._recent_timestamps) >= self.window_max_calls:
                window_wait = (self._recent_timestamps[0] + self.window_sec) - now
            cooldown_wait = max(0.0, self._cooldown_until - now)
            token_wait = 0.0
            if self.tokens < effective_tokens:
                token_wait = (effective_tokens - self.tokens) / self.rate
            wait_time = max(spacing_wait, token_wait, post_wait, window_wait, cooldown_wait)
            if wait_time <= 0.0:
                self.tokens -= effective_tokens
                self._last_acquire = now
                if self.window_max_calls > 0:
                    self._recent_timestamps.append(now)
                self.acquire_count += 1
                return 0.0
            return wait_time

    def record_completion(self) -> None:
        """Anchors post-response spacing and sliding window to actual server response time."""
        with self._lock:
            now = time.monotonic()
            self._last_complete = now
            if self._recent_timestamps:
                self._recent_timestamps[-1] = now

    def record_rate_limit_hit(self, cooldown_sec: float = 0.5) -> None:
        """Enforces a shared cooldown across all callers after receiving EGW00201 / HTTP 429."""
        with self._lock:
            self._cooldown_until = max(
                self._cooldown_until, time.monotonic() + max(0.0, float(cooldown_sec))
            )

    def acquire_sync(self, tokens: float = 1.0) -> None:
        """Synchronously acquire token(s), blocking if necessary."""
        while True:
            wait_time = self._try_acquire(tokens)
            if wait_time <= 0.0:
                return
            time.sleep(max(0.005, wait_time))

    async def acquire_async(self, tokens: float = 1.0) -> None:
        """Asynchronously acquire token(s), awaiting if necessary."""
        while True:
            wait_time = self._try_acquire(tokens)
            if wait_time <= 0.0:
                return
            await asyncio.sleep(max(0.005, wait_time))


_LIMITER_REGISTRY_LOCK = threading.Lock()
_LIMITER_SINGLETONS: dict[str, RateLimiter] = {}


def reset_rate_limiters() -> None:
    """Clears process-wide rate-limiter singletons (primarily for isolated tests)."""
    with _LIMITER_REGISTRY_LOCK:
        _LIMITER_SINGLETONS.clear()


def get_rate_limiter(env: str = "real", reset: bool = False) -> RateLimiter:
    """
    Returns process-wide shared rate limiter singleton per normalized environment.
    KIS Live (real): emp. sliding cap <= 7 calls / 1.05s + 145ms start / 100ms post-response gap (0 EGW00201).
    KIS Mock (vts):  <= 2 calls / 1.10s + 350ms post-response gap (conservative).
    """
    norm_env = "vts" if str(env or "").strip().lower() == "vts" else "real"
    with _LIMITER_REGISTRY_LOCK:
        if reset:
            _LIMITER_SINGLETONS.pop(norm_env, None)
        limiter = _LIMITER_SINGLETONS.get(norm_env)
        if limiter is None:
            if norm_env == "vts":
                limiter = RateLimiter(
                    rate=1.8,
                    capacity=1.0,
                    min_interval_sec=0.55,
                    min_post_response_sec=0.35,
                    window_max_calls=2,
                    window_sec=1.10,
                )
            else:
                limiter = RateLimiter(
                    rate=7.0,
                    capacity=1.0,
                    min_interval_sec=0.145,
                    min_post_response_sec=0.10,
                    window_max_calls=7,
                    window_sec=1.05,
                )
            _LIMITER_SINGLETONS[norm_env] = limiter
        return limiter
