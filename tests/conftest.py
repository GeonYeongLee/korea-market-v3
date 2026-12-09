"""
Shared pytest configuration & test isolation fixtures.
Ensures unit tests never write telemetry records into production `logs/`.
"""

from __future__ import annotations

from collections.abc import Iterator
from pathlib import Path

import pytest


@pytest.fixture(scope="session", autouse=True)
def _isolate_session_telemetry(tmp_path_factory: pytest.TempPathFactory) -> Iterator[None]:
    """Session-wide safety net keeping global telemetry away from production `logs/`."""
    from core.telemetry import telemetry

    orig_logs_dir = telemetry.logs_dir
    orig_audit_enabled = telemetry.audit_enabled
    telemetry.flush()
    telemetry.set_logs_dir(tmp_path_factory.mktemp("session_telemetry_logs"))
    try:
        yield
    finally:
        telemetry.flush()
        telemetry.set_logs_dir(orig_logs_dir)
        telemetry.set_audit_enabled(orig_audit_enabled)


@pytest.fixture(autouse=True)
def _isolate_global_telemetry(tmp_path: Path) -> Iterator[None]:
    """Redirects global `core.telemetry.telemetry` singleton to `tmp_path` per test."""
    from core.telemetry import telemetry

    orig_logs_dir = telemetry.logs_dir
    orig_audit_enabled = telemetry.audit_enabled
    telemetry.flush()
    telemetry.set_logs_dir(tmp_path / "telemetry_logs")
    try:
        yield
    finally:
        telemetry.flush()
        telemetry.set_logs_dir(orig_logs_dir)
        telemetry.set_audit_enabled(orig_audit_enabled)
