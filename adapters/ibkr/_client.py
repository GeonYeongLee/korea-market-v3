"""Shared lazy loader for `ib_async` (preferred) / `ib_insync` (fallback)."""
from __future__ import annotations

from typing import Any


def import_ibkr_module() -> Any:
    """Imports `ib_async` or falls back to `ib_insync`, raising clear ImportError if neither exists."""
    try:
        import ib_async as mod  # type: ignore
        return mod
    except ImportError:
        try:
            import ib_insync as mod  # type: ignore
            return mod
        except ImportError as exc:
            raise ImportError(
                "Neither 'ib_async' nor 'ib_insync' is installed. Install 'ib_async' (recommended) for IBKR TWS connectivity."
            ) from exc
