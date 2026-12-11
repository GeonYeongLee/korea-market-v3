"""Unit tests for v4/core/ports/audit.py (100% line + branch coverage)."""
from __future__ import annotations

from datetime import datetime

from v4.core.ports.audit import NullAuditSink


def test_null_audit_sink_noop() -> None:
    sink = NullAuditSink()
    sink.emit("ENTRY_SIGNAL", datetime(2026, 12, 8, 9, 1), symbol="005930", price=50_000.0)
    sink.close()
