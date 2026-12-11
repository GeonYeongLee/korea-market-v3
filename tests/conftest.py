"""
Shared pytest configuration & test isolation fixtures.
Gates legacy `core.telemetry` isolation so `tests/unit/core/**` never imports legacy telemetry singletons.
"""
from __future__ import annotations

from collections.abc import Iterator
from pathlib import Path

import pytest


def _is_pure_core_node(path_str: str) -> bool:
    norm = path_str.replace("\\", "/")
    return "tests/unit/core/" in norm


@pytest.fixture(scope="session", autouse=True)
def _isolate_session_telemetry(
    request: pytest.FixtureRequest, tmp_path_factory: pytest.TempPathFactory
) -> Iterator[None]:
    """Redirects session telemetry away from `logs/` unless running pure unit/core only."""
    items = getattr(request.session, "items", [])
    if items and all(_is_pure_core_node(str(getattr(it, "fspath", ""))) for it in items):
        yield
        return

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
def _isolate_global_telemetry(request: pytest.FixtureRequest, tmp_path: Path) -> Iterator[None]:
    """Redirects global `core.telemetry.telemetry` singleton per test, skipping `tests/unit/core/**`."""
    if _is_pure_core_node(str(getattr(request.node, "fspath", ""))):
        yield
        return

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
