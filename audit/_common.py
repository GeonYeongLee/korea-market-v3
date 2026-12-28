"""Shared contract result dataclass and AST DIP/line-cap checker for strategy audits."""

from __future__ import annotations

import ast
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

FORBIDDEN_STRATEGY_MODULES: frozenset[str] = frozenset(
    {
        "pandas",
        "pyarrow",
        "duckdb",
        "os",
        "pathlib",
        "requests",
        "aiohttp",
        "reporting",
        "adapters",
        "engine.runner",
        "engine.cli",
        "engine.live_cli",
        "engine.event_handlers",
        "engine.order_executor",
        "engine.position_store",
        "engine.audit_sink",
        "core.telemetry",
        "core.rest_client",
    }
)


@dataclass(slots=True)
class ContractCheckResult:
    """Individual contract verification result."""

    category: str
    name: str
    passed: bool
    message: str
    details: dict[str, Any] = field(default_factory=dict)


def _is_forbidden(mod: str) -> bool:
    return any(mod == f or mod.startswith(f + ".") for f in FORBIDDEN_STRATEGY_MODULES)


def verify_strategy_modules_ast_dip(
    module_names: tuple[str, ...],
    *,
    category: str,
    name: str,
    ok_message: str,
    max_lines: int = 300,
) -> ContractCheckResult:
    """Verifies pure-sync, zero-I/O DIP imports and `<= max_lines` SRP cap across strategy files."""
    root = Path(__file__).resolve().parent.parent / "strategy"
    issues: list[str] = []
    for mod_file in module_names:
        path = root / mod_file
        if not path.is_file():
            issues.append(f"missing:{mod_file}")
            continue
        src = path.read_text(encoding="utf-8")
        n_lines = len(src.splitlines())
        if n_lines > max_lines:
            issues.append(f"lines>{max_lines}:{mod_file}({n_lines})")
        for node in ast.walk(ast.parse(src, filename=str(path))):
            if isinstance(node, ast.Import):
                for alias in node.names:
                    if _is_forbidden(alias.name):
                        issues.append(f"import:{mod_file}:{alias.name}")
            elif isinstance(node, ast.ImportFrom) and node.module and _is_forbidden(node.module):
                issues.append(f"from:{mod_file}:{node.module}")
    ok = not issues
    return ContractCheckResult(
        category,
        name,
        ok,
        ok_message if ok else f"Violations: {issues}",
    )
