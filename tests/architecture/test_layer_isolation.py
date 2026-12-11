"""AST-enforced Layer Isolation, Dependency DAG, Pure Core, and 300-line SRP Tests."""
from __future__ import annotations

import ast
from pathlib import Path
from typing import Dict, List, Tuple

REPO_ROOT = Path(__file__).resolve().parents[2]
MAX_MODULE_LINES = 300

FORBIDDEN_CORE_MODULES = (
    "v4.engines",
    "v4.strategies",
    "v4.adapters",
    "v4.app",
    "audit",
    "config",
    "core",
    "requests",
    "websockets",
    "aiohttp",
    "ib_async",
    "ib_insync",
    "sqlite3",
    "socket",
)

FORBIDDEN_LEGACY_V4_MODULES = (
    "v4.interfaces",
    "v4.models",
    "v4.market_models",
    "v4.order_models",
    "v4.market_rules",
    "v4.ports_ext",
    "v4.risk",
    "v4.position_store",
    "v4.audit_sink",
    "v4.engine_plugin",
    "v4.runner",
    "v4.portfolio_coordinator",
    "v4.order_executor",
    "v4.event_handlers",
    "v4.candidate_gate",
    "v4.forming_bar",
    "v4.cli",
    "v4.live_cli",
    "v4.strategy",
    "v4.nq",
)


def _iter_py(root: Path) -> List[Path]:
    if not root.exists():
        return []
    return sorted(p for p in root.rglob("*.py") if "__pycache__" not in p.parts)


def _imported_modules(path: Path) -> List[str]:
    tree = ast.parse(path.read_text(encoding="utf-8-sig"))
    mods: List[str] = []
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            for alias in node.names:
                mods.append(alias.name)
        elif isinstance(node, ast.ImportFrom) and node.module:
            mods.append(node.module)
    return mods


def test_core_layer_purity_and_zero_io() -> None:
    core_dir = REPO_ROOT / "v4" / "core"
    py_files = _iter_py(core_dir)
    assert py_files, "v4/core must contain modules"
    for py in py_files:
        mods = _imported_modules(py)
        for m in mods:
            assert not m.startswith(FORBIDDEN_CORE_MODULES), f"Core forbidden import {m} in {py}"
            assert not m.startswith(FORBIDDEN_LEGACY_V4_MODULES), f"Core legacy import {m} in {py}"
        tree = ast.parse(py.read_text(encoding="utf-8-sig"))
        for node in ast.walk(tree):
            if isinstance(node, ast.Attribute) and node.attr in ("now", "utcnow", "environ", "open"):
                if isinstance(node.value, ast.Name) and node.value.id in ("datetime", "os"):
                    raise AssertionError(f"Non-pure call/attr {node.value.id}.{node.attr} in {py}")
            if isinstance(node, ast.Call) and isinstance(node.func, ast.Name) and node.func.id == "open":
                raise AssertionError(f"Built-in open() forbidden in {py}")


def test_layered_dag_isolation_across_engines_strategies_and_adapters() -> None:
    # 1. Engines Spot vs Futures never cross-import or import strategies/adapters/app/legacy shims
    for sub, other in (("spot", "futures"), ("futures", "spot")):
        for py in _iter_py(REPO_ROOT / "v4" / "engines" / sub):
            for m in _imported_modules(py):
                assert not m.startswith((f"v4.engines.{other}", "v4.strategies", "v4.adapters", "v4.app", *FORBIDDEN_LEGACY_V4_MODULES)), (
                    f"Engine {sub} violation {m} in {py}"
                )

    # 2. Strategies never import engines/adapters/app/other strategy packages/legacy shims
    strat_root = REPO_ROOT / "v4" / "strategies"
    for py in _iter_py(strat_root):
        rel = py.relative_to(strat_root)
        if rel.name == "__init__.py" and len(rel.parts) == 2:
            own_pkg = f"v4.strategies.{rel.parts[0]}"
        elif len(rel.parts) >= 2:
            own_pkg = f"v4.strategies.{'.'.join(rel.parts[:2])}"
        else:
            own_pkg = "v4.strategies"
        for m in _imported_modules(py):
            assert not m.startswith(("v4.engines", "v4.adapters", "v4.app", *FORBIDDEN_LEGACY_V4_MODULES)), (
                f"Strategy violation {m} in {py}"
            )
            if m.startswith("v4.strategies.") and not m.startswith(own_pkg):
                raise AssertionError(f"Cross-strategy import {m} in {py}")

    # 3. Migrated adapters never import engines/strategies/app/other vendor folders/legacy shims
    migrated_adapter_dirs = [
        ("common", ()),
        ("kis/kr_spot", ("ibkr", "kiwoom", "meritz", "sim")),
        ("kis/us_futures", ("ibkr", "kiwoom", "meritz", "sim")),
        ("kiwoom", ("kis", "ibkr", "meritz", "sim")),
        ("meritz", ("kis", "ibkr", "kiwoom", "sim")),
        ("sim", ("kis", "ibkr", "kiwoom", "meritz")),
    ]
    adp_root = REPO_ROOT / "v4" / "adapters"
    for rel_dir, others in migrated_adapter_dirs:
        v_dir = adp_root / rel_dir
        other_vendors = tuple(f"v4.adapters.{ov}" for ov in others)
        for py in _iter_py(v_dir):
            for m in _imported_modules(py):
                assert not m.startswith(("v4.engines", "v4.strategies", "v4.app", *other_vendors, *FORBIDDEN_LEGACY_V4_MODULES)), (
                    f"Adapter {rel_dir} violation {m} in {py}"
                )

    # 4. Aligned audit modules (excluding nq_verifier.py until Phase 3) depend only on v4.core / v4.engines / audit
    for py in _iter_py(REPO_ROOT / "audit"):
        if py.name == "nq_verifier.py":
            continue
        for m in _imported_modules(py):
            assert not m.startswith(("v4.adapters", "v4.strategies", "v4.app", *FORBIDDEN_LEGACY_V4_MODULES)), (
                f"Audit violation {m} in {py}"
            )
        assert len(py.read_text(encoding="utf-8-sig").splitlines()) <= MAX_MODULE_LINES, (
            f"SRP 300-line limit exceeded in audit: {py}"
        )

    # 5. New architecture directories enforce <= 300 lines per module (SRP)
    for layer in ("core", "engines", "strategies", "adapters/common", "adapters/kis/kr_spot", "adapters/kis/us_futures", "adapters/sim", "adapters/kiwoom", "adapters/meritz", "app"):
        for py in _iter_py(REPO_ROOT / "v4" / layer):
            line_count = len(py.read_text(encoding="utf-8-sig").splitlines())
            assert line_count <= MAX_MODULE_LINES, f"SRP 300-line limit exceeded ({line_count} lines): {py}"
