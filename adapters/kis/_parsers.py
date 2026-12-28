"""
Shared defensive scalar parsers for KIS REST/WebSocket payloads.
"""

from __future__ import annotations

from typing import Any


def safe_float(val: Any, default: float = 0.0) -> float:
    """Parses `val` as float, returning `default` on None, empty string, or parse error."""
    try:
        if val is None:
            return default
        s = str(val).strip()
        return float(s) if s else default
    except (ValueError, TypeError):
        return default


def safe_int(val: Any, default: int = 0) -> int:
    """Parses `val` as int (via float), returning `default` on None, empty string, or parse error."""
    try:
        if val is None:
            return default
        s = str(val).strip()
        return int(float(s)) if s else default
    except (ValueError, TypeError):
        return default


def parse_optional_float(raw: Any) -> float | None:
    """Parses `raw` as float, returning `None` on None, empty string, or parse error."""
    if raw is None or str(raw).strip() == "":
        return None
    try:
        return float(raw)
    except (ValueError, TypeError):
        return None


def parse_orderable_cash_basis(psbl: dict[str, Any] | None) -> float | None:
    """Returns non-negative finite KIS sizing basis (`nrcvb_buy_amt`, else `max_buy_amt`)."""
    import math

    if not isinstance(psbl, dict):
        return None
    for key in ("nrcvb_buy_amt", "max_buy_amt"):
        parsed = parse_optional_float(psbl.get(key))
        if parsed is not None and math.isfinite(parsed) and parsed >= 0.0:
            return parsed
    return None
