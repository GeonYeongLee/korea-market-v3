"""
Token Bucket Rate Limiter
Ensures KIS Open API rate limits (20 req/s max) and sub-second burst windows are never breached.
"""
from __future__ import annotations

import asyncio
import threading
import time
from typing import Dict, Optional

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
        capacity: Optional[float] = None,
        min_interval_sec: float = 0.0,
    ):
        self.rate = max(1e-6, float(rate))
        self.capacity = max(1e-6, float(capacity if capacity is not None else self.rate))
        self.min_interval_sec = max(0.0, float(min_interval_sec))
        self.tokens = self.capacity
        self.last_update = time.monotonic()
        self._last_acquire: float = 0.0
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
            spacing_wait = 0.0
            if self.min_interval_sec > 0.0 and self._last_acquire > 0.0:
                spacing_wait = (self._last_acquire + self.min_interval_sec) - now
            token_wait = 0.0
            if self.tokens < effective_tokens:
                token_wait = (effective_tokens - self.tokens) / self.rate
            wait_time = max(spacing_wait, token_wait)
            if wait_time <= 0.0:
                self.tokens -= effective_tokens
                self._last_acquire = now
                self.acquire_count += 1
                return 0.0
            return wait_time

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
_LIMITER_SINGLETONS: Dict[str, RateLimiter] = {}


def reset_rate_limiters() -> None:
    """Clears process-wide rate-limiter singletons (primarily for isolated tests)."""
    with _LIMITER_REGISTRY_LOCK:
        _LIMITER_SINGLETONS.clear()


def get_rate_limiter(env: str = "real", reset: bool = False) -> RateLimiter:
    """
    Returns process-wide shared rate limiter singleton per normalized environment.
    KIS Live (real): 20 TPS max -> 12.0 TPS, capacity 2.0, 80ms min spacing (prevents sub-second EGW00201 bursts)
    KIS Mock (vts):  2 TPS max  -> 1.8 TPS, capacity 1.0 (conservative, prevents EGW00201)
    """
    norm_env = "vts" if str(env or "").strip().lower() == "vts" else "real"
    with _LIMITER_REGISTRY_LOCK:
        if reset:
            _LIMITER_SINGLETONS.pop(norm_env, None)
        limiter = _LIMITER_SINGLETONS.get(norm_env)
        if limiter is None:
            if norm_env == "vts":
                limiter = RateLimiter(rate=1.8, capacity=1.0)
            else:
                limiter = RateLimiter(rate=12.0, capacity=2.0, min_interval_sec=0.08)
            _LIMITER_SINGLETONS[norm_env] = limiter
        return limiter
