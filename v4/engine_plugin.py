"""
Top-level Unified Engine Plugin Contract (`ITradingEnginePlugin`) for Korea Market v4.

Provides a thin, non-invasive wrapper unifying:
- Spot Equities (`SpotEnginePlugin` wrapping `UnifiedTradingRunner` or `PortfolioCoordinator`
  for KR/US stocks such as `anchor_overnight` and `all_weather`), and
- Futures (`FuturesEnginePlugin` wrapping `NqLiveTradingRunner` for CME NQ/MNQ and KRX futures),
behind a single lifecycle, portfolio state, and emergency-stop contract (`MultiEngineOrchestrator`).
"""
from __future__ import annotations

import asyncio
from abc import ABC, abstractmethod
from dataclasses import dataclass, field
from datetime import date
from enum import Enum
from typing import Any, Dict, List, Optional, Tuple

from v4.models import AccountBalance, Position, TradeRecord


class MarketKind(str, Enum):
    SPOT = "SPOT"
    FUTURES = "FUTURES"


@dataclass(frozen=True, slots=True)
class EngineDescriptor:
    """Immutable metadata describing a registered spot or futures trading plugin."""

    plugin_id: str
    market_kind: MarketKind
    market_region: str
    asset_class: str
    broker_name: str
    is_simulated: bool
    symbols: Tuple[str, ...] = ()
    metadata: Dict[str, Any] = field(default_factory=dict)


@dataclass(slots=True)
class EngineRunSummary:
    """Standardized post-run execution summary emitted by every engine plugin."""

    plugin_id: str
    market_kind: MarketKind
    trades: List[TradeRecord]
    total_net_pnl: float
    trade_count: int
    open_positions: Dict[str, Position]
    metadata: Dict[str, Any] = field(default_factory=dict)


class ITradingEnginePlugin(ABC):
    """Unified top-level lifecycle contract shared across Spot and Futures engines."""

    @property
    @abstractmethod
    def descriptor(self) -> EngineDescriptor:
        """Returns immutable descriptor identifying this engine plugin."""

    @abstractmethod
    async def run(
        self,
        *,
        start_date: Optional[date] = None,
        end_date: Optional[date] = None,
    ) -> EngineRunSummary:
        """Executes the underlying engine loop and returns a standardized summary."""

    @abstractmethod
    def request_stop(self) -> None:
        """Signals the underlying runner/feed loop to exit gracefully."""

    @abstractmethod
    def get_positions(self) -> Dict[str, Position]:
        """Returns currently open positions owned by this engine plugin."""

    @abstractmethod
    def get_completed_trades(self) -> List[TradeRecord]:
        """Returns completed trades recorded by this engine plugin."""

    @abstractmethod
    def get_balance(self) -> AccountBalance:
        """Returns current account balance snapshot."""

    @abstractmethod
    async def emergency_stop(self, reason: str) -> None:
        """Requests immediate stop, cancels open orders, and invokes broker kill-switch if present."""


class SpotEnginePlugin(ITradingEnginePlugin):
    """Non-invasive wrapper for `UnifiedTradingRunner` or `PortfolioCoordinator` (Spot equities)."""

    def __init__(
        self,
        target: Any,
        *,
        plugin_id: Optional[str] = None,
        market_region: str = "KR",
        asset_class: str = "KR_EQUITY",
        broker_name: Optional[str] = None,
        is_simulated: Optional[bool] = None,
        symbols: Tuple[str, ...] = (),
        metadata: Optional[Dict[str, Any]] = None,
    ) -> None:
        self._target = target
        self._broker = target.broker
        self._feed = target.feed
        is_coord = hasattr(target, "runners")
        if plugin_id is None:
            if is_coord:
                plugin_id = "+".join(
                    str(getattr(getattr(r, "strategy", None), "strategy_id", "spot"))
                    for r in target.runners
                ) or "spot_coordinator"
            else:
                strat = getattr(target, "strategy", None)
                plugin_id = str(getattr(strat, "strategy_id", None) or getattr(strat, "name", "spot_engine"))

        if broker_name is None:
            broker_name = str(getattr(self._broker, "broker_name", type(self._broker).__name__))
        if is_simulated is None:
            sim_attr = getattr(self._broker, "is_simulated", None)
            if sim_attr is not None:
                is_simulated = bool(sim_attr)
            else:
                bname = type(self._broker).__name__.lower()
                is_simulated = ("backtest" in bname) or ("mock" in bname) or bool(getattr(self._broker, "dry_run", False))

        self._descriptor = EngineDescriptor(
            plugin_id=plugin_id,
            market_kind=MarketKind.SPOT,
            market_region=market_region,
            asset_class=asset_class,
            broker_name=broker_name,
            is_simulated=bool(is_simulated),
            symbols=tuple(symbols),
            metadata=dict(metadata or {"coordinator": is_coord}),
        )

    @property
    def descriptor(self) -> EngineDescriptor:
        return self._descriptor

    async def run(
        self,
        *,
        start_date: Optional[date] = None,
        end_date: Optional[date] = None,
    ) -> EngineRunSummary:
        raw = await self._target.run(start_date=start_date, end_date=end_date)
        if isinstance(raw, dict):
            trades: List[TradeRecord] = []
            for v in raw.values():
                trades.extend(v)
        elif raw is not None:
            trades = list(raw)
        else:
            trades = self.get_completed_trades()
        total_net = float(sum(t.net_pnl for t in trades))
        return EngineRunSummary(
            plugin_id=self._descriptor.plugin_id,
            market_kind=MarketKind.SPOT,
            trades=trades,
            total_net_pnl=total_net,
            trade_count=len(trades),
            open_positions=self.get_positions(),
            metadata=dict(self._descriptor.metadata),
        )

    def request_stop(self) -> None:
        if hasattr(self._target, "runners"):
            for r in self._target.runners:
                r._running = False
        elif hasattr(self._target, "_running"):
            self._target._running = False
        req_stop = getattr(self._feed, "request_stop", None)
        if callable(req_stop):
            req_stop()

    def get_positions(self) -> Dict[str, Position]:
        return dict(self._broker.get_positions())

    def get_completed_trades(self) -> List[TradeRecord]:
        return list(self._broker.get_completed_trades())

    def get_balance(self) -> AccountBalance:
        return self._broker.get_balance()

    async def emergency_stop(self, reason: str) -> None:
        self.request_stop()
        cancel_fn = getattr(self._broker, "cancel_pending", None)
        if callable(cancel_fn):
            await cancel_fn()
        ks_fn = getattr(self._broker, "emergency_kill_switch", None)
        if callable(ks_fn):
            await ks_fn(reason)


class FuturesEnginePlugin(ITradingEnginePlugin):
    """Adapter-agnostic wrapper exposing `NqLiveTradingRunner` as an `ITradingEnginePlugin`."""

    def __init__(
        self,
        runner: Any,
        *,
        plugin_id: Optional[str] = None,
        market_region: Optional[str] = None,
        asset_class: Optional[str] = None,
        metadata: Optional[Dict[str, Any]] = None,
    ) -> None:
        self._runner = runner
        spec = getattr(runner, "contract_spec", None)
        strat = getattr(runner, "strategy", None)
        broker = runner.broker

        if plugin_id is None:
            plugin_id = str(getattr(strat, "name", None) or getattr(spec, "name", "futures_engine"))

        eff_region = market_region or str(getattr(spec, "market_region", "US"))
        eff_asset = asset_class or str(getattr(spec, "asset_class", "US_FUTURE"))
        symbols = tuple(
            s for s in (getattr(runner, "nq_symbol", ""), getattr(runner, "mnq_symbol", "")) if s
        )
        merged_meta: Dict[str, Any] = {
            "profile": getattr(getattr(runner, "cfg", None), "profile", ""),
            "spec_name": getattr(spec, "name", ""),
        }
        if metadata:
            merged_meta.update(metadata)

        self._descriptor = EngineDescriptor(
            plugin_id=plugin_id,
            market_kind=MarketKind.FUTURES,
            market_region=eff_region,
            asset_class=eff_asset,
            broker_name=str(broker.broker_name),
            is_simulated=bool(broker.is_simulated),
            symbols=symbols,
            metadata=merged_meta,
        )

    @property
    def runner(self) -> Any:
        return self._runner

    @property
    def descriptor(self) -> EngineDescriptor:
        return self._descriptor

    async def run(
        self,
        *,
        start_date: Optional[date] = None,
        end_date: Optional[date] = None,
    ) -> EngineRunSummary:
        if start_date is not None or end_date is not None:
            set_range = getattr(self._runner.feed, "set_date_range", None)
            if callable(set_range):
                set_range(start_date=start_date, end_date=end_date)
        await self._runner.run(dry_run=self._runner.broker.is_simulated)
        trades = self.get_completed_trades()
        total_net = float(sum(t.net_pnl for t in trades))
        return EngineRunSummary(
            plugin_id=self._descriptor.plugin_id,
            market_kind=MarketKind.FUTURES,
            trades=trades,
            total_net_pnl=total_net,
            trade_count=len(trades),
            open_positions=self.get_positions(),
            metadata=dict(self._descriptor.metadata),
        )

    def request_stop(self) -> None:
        self._runner.request_stop()

    def get_positions(self) -> Dict[str, Position]:
        return dict(self._runner.broker.get_positions())

    def get_completed_trades(self) -> List[TradeRecord]:
        return list(self._runner.broker.get_completed_trades())

    def get_balance(self) -> AccountBalance:
        return self._runner.broker.get_balance()

    async def emergency_stop(self, reason: str) -> None:
        self.request_stop()
        await self._runner.broker.emergency_kill_switch(reason)


class MultiEngineOrchestrator:
    """Runs and coordinates any heterogeneous collection of Spot and Futures engine plugins."""

    def __init__(self, plugins: Optional[List[ITradingEnginePlugin]] = None) -> None:
        self._plugins: Dict[str, ITradingEnginePlugin] = {}
        for p in plugins or []:
            self.register(p)

    def register(self, plugin: ITradingEnginePlugin) -> None:
        pid = plugin.descriptor.plugin_id
        if pid in self._plugins:
            raise ValueError(f"Duplicate engine plugin_id: {pid!r}")
        self._plugins[pid] = plugin

    def unregister(self, plugin_id: str) -> Optional[ITradingEnginePlugin]:
        return self._plugins.pop(plugin_id, None)

    def get(self, plugin_id: str) -> Optional[ITradingEnginePlugin]:
        return self._plugins.get(plugin_id)

    @property
    def plugins(self) -> Dict[str, ITradingEnginePlugin]:
        return dict(self._plugins)

    def list_descriptors(self) -> List[EngineDescriptor]:
        return [p.descriptor for p in self._plugins.values()]

    async def run_all(
        self,
        *,
        start_date: Optional[date] = None,
        end_date: Optional[date] = None,
    ) -> Dict[str, EngineRunSummary]:
        if not self._plugins:
            return {}
        pids = list(self._plugins.keys())
        summaries = await asyncio.gather(
            *(self._plugins[pid].run(start_date=start_date, end_date=end_date) for pid in pids)
        )
        return dict(zip(pids, summaries))

    def request_stop_all(self) -> None:
        for plugin in self._plugins.values():
            plugin.request_stop()

    async def emergency_stop_all(self, reason: str = "ORCHESTRATOR_EMERGENCY_STOP") -> None:
        self.request_stop_all()
        if not self._plugins:
            return
        await asyncio.gather(*(p.emergency_stop(reason) for p in self._plugins.values()))
