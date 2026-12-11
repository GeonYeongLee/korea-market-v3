"""Lazy PEP 562 compatibility barrel for `core` (eliminates eager telemetry/thread side-effects)."""
from __future__ import annotations

import importlib
from typing import Any, Dict, Tuple

_EXPORTS: dict[str, tuple[str, str]] = {
    "get_krx_tick_size": ("core.krx_ticks", "get_krx_tick_size"),
    "round_to_krx_tick": ("core.krx_ticks", "round_to_krx_tick"),
    "add_krx_ticks": ("core.krx_ticks", "add_krx_ticks"),
    "setup_logger": ("core.logging", "setup_logger"),
    "TokenManager": ("core.auth", "TokenManager"),
    "RateLimiter": ("core.rate_limiter", "RateLimiter"),
    "get_rate_limiter": ("core.rate_limiter", "get_rate_limiter"),
    "KISRestClient": ("core.rest_client", "KISRestClient"),
    "get_krx_name_map": ("core.krx_symbols", "get_krx_name_map"),
    "get_krx_code_map": ("core.krx_symbols", "get_krx_code_map"),
    "get_name_by_symbol": ("core.krx_symbols", "get_name_by_symbol"),
    "get_symbol_by_name": ("core.krx_symbols", "get_symbol_by_name"),
    "refresh_krx_symbols": ("core.krx_symbols", "refresh_krx_symbols"),
    "TelemetryManager": ("core.telemetry", "TelemetryManager"),
    "telemetry": ("core.telemetry", "telemetry"),
}

__all__ = list(_EXPORTS.keys())


def __getattr__(name: str) -> Any:
    if name in _EXPORTS:
        mod_name, attr_name = _EXPORTS[name]
        return getattr(importlib.import_module(mod_name), attr_name)
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
