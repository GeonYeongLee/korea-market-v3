"""Futures contract sizers (risk-budget to discrete legs)."""
from __future__ import annotations

from typing import Any

from v4.core.assets import FuturesContractSpec
from v4.core.models import EntryIntent
from v4.core.ports.strategy import IFuturesSizer
from v4.engines.futures.models import allocate_futures_contracts


def _spec_from(specs: dict[str, Any], intent: EntryIntent) -> FuturesContractSpec:
    spec = specs.get("__contract_spec__") or specs.get(intent.engine) or specs.get("default")
    if isinstance(spec, FuturesContractSpec):
        return spec
    # Fallback: CME NQ bundle (primary NQ / micro MNQ).
    return FuturesContractSpec()


class RiskBasedSizer(IFuturesSizer):
    """Allocate primary/micro legs from risk budget and stop distance."""

    def allocate(self, intent: EntryIntent, equity: float, specs: dict[str, Any]) -> dict[str, int]:
        spec = _spec_from(specs, intent)
        alloc = allocate_futures_contracts(
            spec,
            risk_budget=float(intent.risk_budget),
            sl_distance_pts=float(intent.sl_dist),
            max_equiv=int(intent.max_equiv),
            min_equiv=1,
            micro_only=bool(intent.metadata.get("mnq_only", False)),
        )
        out: dict[str, int] = {}
        if alloc.nq_contracts > 0:
            out[spec.primary_root] = int(alloc.nq_contracts)
        if alloc.mnq_contracts > 0 and spec.micro_root:
            out[spec.micro_root] = int(alloc.mnq_contracts)
        if not out:
            out[spec.primary_root] = 1
        return out


class MultiLegSizer(IFuturesSizer):
    """Allocate using an explicit leg map supplied in intent metadata."""

    def allocate(self, intent: EntryIntent, equity: float, specs: dict[str, Any]) -> dict[str, int]:
        legs = intent.metadata.get("leg_quantities")
        if isinstance(legs, dict) and legs:
            return {str(k): int(v) for k, v in legs.items() if int(v) > 0}
        return RiskBasedSizer().allocate(intent, equity, specs)


class FixedQtySizer(IFuturesSizer):
    """Single-leg fixed quantity sizer."""

    def __init__(self, quantity: int = 1) -> None:
        self.quantity = int(quantity)

    def allocate(self, intent: EntryIntent, equity: float, specs: dict[str, Any]) -> dict[str, int]:
        spec = _spec_from(specs, intent)
        return {spec.primary_root: self.quantity}
