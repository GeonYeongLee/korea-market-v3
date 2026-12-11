"""Unit tests for v4.strategies.spot registries and v4.engines.spot components."""
from __future__ import annotations

from datetime import datetime, time, timedelta
from typing import Dict, List, Optional
from zoneinfo import ZoneInfo

import pytest

import v4.strategies.spot  # noqa: F401  (registers all_weather, anchor_overnight, combined)
from v4.core.models import (
    AccountBalance,
    ExecutionMode,
    MinuteBar,
    OrderEvent,
    OrderRequest,
    OrderSide,
    OrderStatus,
    Position,
    TickEvent,
    TradeRecord,
)
from v4.core.ports import (
    BrokerCapabilities,
    ExecutionCallback,
    IBrokerPort,
    IPositionStore,
)
from v4.core.registry import StrategyRegistry
from v4.engines.spot import (
    CompositeSpotStrategy,
    ScopedBrokerAdapter,
)
from v4.engines.spot.forming_bar import update_forming_bar

KST = ZoneInfo("Asia/Seoul")


class _MiniBroker(IBrokerPort):
    broker_name = "mini"
    account_id = "acct_mini"
    is_simulated = True

    def __init__(self) -> None:
        self.callbacks: List[ExecutionCallback] = []
        self.positions: Dict[str, Position] = {}
        self.locked_reasons: List[str] = []

    def capabilities(self) -> BrokerCapabilities:
        return BrokerCapabilities()

    async def start(self) -> None:
        return None

    async def stop(self) -> None:
        return None

    def get_balance(self) -> AccountBalance:
        return AccountBalance(cash=10_000_000.0, total_equity=10_000_000.0)

    def get_position(self, symbol: str) -> Optional[Position]:
        return self.positions.get(symbol)

    def get_positions(self) -> Dict[str, Position]:
        return dict(self.positions)

    async def submit_order(self, req: OrderRequest) -> OrderEvent:
        return await self.place_order(req)

    async def place_order(self, req: OrderRequest) -> OrderEvent:
        return OrderEvent(
            order_id="O1", symbol=req.symbol, side=req.side, status=OrderStatus.SUBMITTED,
            requested_price=float(req.price or 0.0), requested_quantity=req.quantity,
            dt=datetime(2026, 12, 1, 9, 1, tzinfo=KST), client_order_id=req.client_order_id,
            tag=req.tag, strategy_id=req.strategy_id, is_entry=req.is_entry, reduce_only=req.reduce_only,
        )

    async def cancel_order(self, order_id: str, symbol: str = "") -> bool:
        return True

    async def cancel_pending(self, symbol: str) -> None:
        return None

    async def check_connectivity(self) -> bool:
        return True

    def on_execution_event(self, callback: ExecutionCallback) -> None:
        self.callbacks.append(callback)

    def on_bar(self, bar: MinuteBar) -> None:
        return None

    def on_tick(self, tick: TickEvent) -> None:
        return None

    def get_pending_orders(self) -> List[OrderEvent]:
        return []

    def get_completed_trades(self) -> List[TradeRecord]:
        return []

    def _lock_new_entries(self, reason: str) -> None:
        self.locked_reasons.append(reason)


def test_spot_strategy_registry_builds_all_blueprints() -> None:
    aw_bp = StrategyRegistry.create("kr_all_weather", execution_mode="pessimistic")
    aw_legacy = StrategyRegistry.create("all_weather", execution_mode="optimistic")
    anc_bp = StrategyRegistry.create("kr_anchor_overnight")
    comb_bps = StrategyRegistry.create("combined", execution_mode="pessimistic")

    assert aw_bp.strategy_id == "all_weather" and aw_legacy.strategy_id == "all_weather"
    assert anc_bp.strategy_id == "anchor_overnight"
    assert len(comb_bps) == 2

    comp = CompositeSpotStrategy.from_blueprint(aw_bp)
    comp.on_day_open(datetime(2026, 12, 1, tzinfo=KST).date())
    assert comp.strategy_id == "all_weather"
    assert comp.current_slot_notional > 0.0


def test_forming_bar_and_scoped_broker_lock_delegation() -> None:
    forming: Dict[str, MinuteBar] = {}
    t0 = datetime(2026, 12, 1, 9, 1, 5, tzinfo=KST)
    t1 = t0 + timedelta(seconds=20)
    b1 = update_forming_bar(forming, TickEvent(symbol="005930", dt=t0, price=70000.0, volume=10, turnover=700000.0))
    b2 = update_forming_bar(forming, TickEvent(symbol="005930", dt=t1, price=70500.0, volume=5, turnover=352500.0))
    assert b1 is b2 and b2.high == 70500.0 and b2.volume == 15

    root = _MiniBroker()
    non_owner = ScopedBrokerAdapter(root, "s2", owns_lifecycle=False, default_owner=False)
    owner = ScopedBrokerAdapter(root, "s1", owns_lifecycle=True)
    non_owner._lock_new_entries("ignored")
    assert root.locked_reasons == []
    owner._lock_new_entries("risk_halt")
    assert root.locked_reasons == ["risk_halt"]
