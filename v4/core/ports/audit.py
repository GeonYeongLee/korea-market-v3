"""Pure Structured Audit Sink Contract & Zero-I/O Null Implementation."""
from __future__ import annotations

from abc import ABC, abstractmethod
from datetime import datetime
from typing import Any


class IAuditSink(ABC):
    """Structured audit trail sink for live/backtest reconciliation."""

    @abstractmethod
    def emit(self, event_type: str, dt: datetime, symbol: str = "", **data: Any) -> None: ...

    def close(self) -> None:
        return None


class NullAuditSink(IAuditSink):
    """Zero-overhead pure no-op audit sink."""

    def emit(self, event_type: str, dt: datetime, symbol: str = "", **data: Any) -> None:
        return None
