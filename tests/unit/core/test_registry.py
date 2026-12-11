"""Unit tests for v4/core/registry.py (100% line + branch coverage)."""
from __future__ import annotations

import pytest

from v4.core.registry import BrokerRegistry, FeedRegistry, Registry, StrategyRegistry


def test_registry_lifecycle_and_snapshot() -> None:
    reg: Registry[str] = Registry("demo")
    snap = reg.snapshot()

    @reg.register("alpha")
    def _build_alpha(v: int = 1) -> str:
        return f"alpha:{v}"

    reg.register("beta", lambda: "beta")
    assert reg.contains("alpha") and reg.contains("beta")
    assert reg.keys() == ("alpha", "beta")
    assert reg.create("alpha", 7) == "alpha:7"
    assert reg.get("beta")() == "beta"

    with pytest.raises(ValueError, match="must not be empty"):
        reg.register("   ", lambda: "x")
    with pytest.raises(ValueError, match="Duplicate"):
        reg.register("alpha", lambda: "dup")
    with pytest.raises(KeyError, match="Unknown"):
        reg.get("missing")

    reg.clear()
    assert reg.keys() == ()
    reg.restore(snap)
    assert reg.keys() == ()

    # Shared module singletons initialized cleanly
    assert StrategyRegistry.name == "strategy"
    assert BrokerRegistry.name == "broker"
    assert FeedRegistry.name == "feed"
