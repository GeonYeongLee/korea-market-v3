"""Spot Engine Plugin & Fail-Closed Emergency Shutdown Orchestration (`v4/app/plugins.py`)."""
from __future__ import annotations

import asyncio
import logging
from datetime import date
from typing import Any, Dict, List, Optional, Tuple

from v4.core.models import AccountBalance, TradeRecord
from v4.core.ports import IBrokerPort, ITradingEnginePlugin, MarketKind
from v4.core.ports.plugin import EngineDescriptor, EngineRunSummary
from v4.engines.spot import SpotPortfolioCoordinator

logger = logging.getLogger("korea_market.v4.app.plugins")


class SpotEnginePlugin(ITradingEnginePlugin):
    """Lifecycle wrapper adapting `SpotPortfolioCoordinator` to `ITradingEnginePlugin`.

    `start()`/`stop()`/`on_emergency_shutdown()` are preserved for `live_spot` wiring;
    emergency shutdown delegates exactly once to root `emergency_kill_switch()`.
    """

    name = "spot"

    def __init__(
        self,
        coordinator: SpotPortfolioCoordinator,
        root_broker: IBrokerPort,
        *,
        plugin_id: Optional[str] = None,
        market_region: str = "KR",
        asset_class: str = "KR_EQUITY",
        broker_name: Optional[str] = None,
        is_simulated: Optional[bool] = None,
        symbols: Tuple[str, ...] = (),
        metadata: Optional[Dict[str, Any]] = None,
    ) -> None:
        self.coordinator = coordinator
        self.root_broker = root_broker
        self._started = False
        if plugin_id is None:
            ids = [str(getattr(r.strategy, "strategy_id", "spot")) for r in coordinator.runners]
            plugin_id = "+".join(ids) if ids else "spot"
        meta: Dict[str, Any] = {"coordinator": True}
        if metadata:
            meta.update(metadata)
        self._descriptor = EngineDescriptor(
            plugin_id=plugin_id,
            market_kind=MarketKind.SPOT,
            market_region=market_region,
            asset_class=asset_class,
            broker_name=broker_name or str(getattr(root_broker, "broker_name", "SpotBroker")),
            is_simulated=bool(root_broker.is_simulated) if is_simulated is None else bool(is_simulated),
            symbols=tuple(symbols),
            metadata=meta,
        )

    @property
    def descriptor(self) -> EngineDescriptor:
        return self._descriptor

    async def run(
        self, *, start_date: Optional[date] = None, end_date: Optional[date] = None
    ) -> EngineRunSummary:
        self._started = True
        try:
            trades = list(await self.coordinator.run(start_date=start_date, end_date=end_date))
        finally:
            self._started = False
        return EngineRunSummary(
            plugin_id=self._descriptor.plugin_id,
            market_kind=MarketKind.SPOT,
            trades=trades,
            total_net_pnl=float(sum(t.net_pnl for t in trades)),
            trade_count=len(trades),
            open_positions=self.get_positions(),
            metadata=dict(self._descriptor.metadata),
        )

    def request_stop(self) -> None:
        for r in self.coordinator.runners:
            r._running = False
        stop_fn = getattr(self.coordinator.feed, "request_stop", None)
        if callable(stop_fn):
            stop_fn()

    def get_positions(self) -> Dict[str, Any]:
        return dict(self.root_broker.get_positions())

    def get_completed_trades(self) -> List[TradeRecord]:
        return list(self.root_broker.get_completed_trades())

    def get_balance(self) -> AccountBalance:
        return self.root_broker.get_balance()

    async def emergency_stop(self, reason: str) -> None:
        self.request_stop()
        await self.root_broker.emergency_kill_switch(reason)

    async def start(self) -> List[TradeRecord]:
        self._started = True
        return await self.coordinator.run()

    async def stop(self) -> None:
        if not self._started:
            return
        self._started = False
        try:
            self.coordinator.feed.request_stop()
            await self.coordinator.finish_all(force_close=False)
        finally:
            await self.coordinator.feed.stop()
            await self.coordinator.broker.stop()

    async def on_emergency_shutdown(self, reason: str) -> Dict[str, Any]:
        logger.critical("[EMERGENCY SHUTDOWN] Triggering kill switch on %s: %s", self.root_broker.account_id, reason)
        result = await self.root_broker.emergency_kill_switch(reason=reason)
        if not result.get("ok"):
            logger.critical("[EMERGENCY KILL SWITCH ABORTED/PARTIAL] %s", result)
        return result


class MultiEngineOrchestrator:
    """Coordinates heterogeneous spot/futures plugins by standardized contract only."""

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
        self, *, start_date: Optional[date] = None, end_date: Optional[date] = None
    ) -> Dict[str, EngineRunSummary]:
        if not self._plugins:
            return {}
        pids = list(self._plugins.keys())
        summaries = await asyncio.gather(
            *(self._plugins[pid].run(start_date=start_date, end_date=end_date) for pid in pids)
        )
        return dict(zip(pids, summaries))

    def request_stop_all(self) -> None:
        for p in self._plugins.values():
            p.request_stop()

    async def emergency_stop_all(self, reason: str = "ORCHESTRATOR_EMERGENCY_STOP") -> None:
        self.request_stop_all()
        if not self._plugins:
            return
        await asyncio.gather(*(p.emergency_stop(reason) for p in self._plugins.values()))
