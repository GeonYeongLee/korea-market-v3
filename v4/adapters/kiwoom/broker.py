"""Kiwoom broker adapter placeholder (Phase 4, offline-safe)."""
from __future__ import annotations

import logging
from typing import Any

from v4.core.models import (
    AccountBalance,
    ExecutionMode,
    MinuteBar,
    OrderEvent,
    OrderRequest,
    Position,
    TickEvent,
    TradeRecord,
)
from v4.core.ports import BrokerCapabilities, ExecutionCallback, IBrokerPort
from v4.core.registry import BrokerRegistry

logger = logging.getLogger("korea_market.v4.adapters.kiwoom.broker")


class KiwoomBrokerAdapter(IBrokerPort):
    """Kiwoom stub: connectivity always fails closed until vendor REST is wired."""

    def __init__(self, profile: Any = None, *, account_id: str = "kiwoom_kr_spot") -> None:
        self._account_id = str(getattr(profile, "account_id", account_id) or account_id)
        self._callbacks: list[ExecutionCallback] = []
        self._positions: dict[str, Position] = {}
        self._pending: list[OrderEvent] = []
        self._trades: list[TradeRecord] = []

    @property
    def broker_name(self) -> str:
        return "kiwoom"

    @property
    def account_id(self) -> str:
        return self._account_id

    @property
    def is_simulated(self) -> bool:
        return False

    def capabilities(self) -> BrokerCapabilities:
        return BrokerCapabilities(supports_limit_tp=True, supports_shorting=False, supports_extended_hours=False)

    def on_execution_event(self, cb: ExecutionCallback) -> None:
        self._callbacks.append(cb)

    def set_execution_mode(self, mode: ExecutionMode) -> None:
        return None

    def get_balance(self) -> AccountBalance:
        return AccountBalance(total_equity=0.0, cash=0.0, positions={}, initial_capital=0.0)

    def get_positions(self) -> dict[str, Position]:
        return dict(self._positions)

    def get_position(self, symbol: str) -> Position | None:
        return self._positions.get(symbol)

    def get_pending_orders(self) -> list[OrderEvent]:
        return list(self._pending)

    def get_completed_trades(self) -> list[TradeRecord]:
        return list(self._trades)

    def on_bar(self, bar: MinuteBar) -> None:
        return None

    def on_tick(self, tick: TickEvent) -> None:
        return None

    async def start(self) -> None:
        return None

    async def stop(self) -> None:
        return None

    async def check_connectivity(self) -> tuple[bool, str]:
        return False, "Kiwoom adapter not wired (Phase 4 stub)"

    async def submit_order(self, req: OrderRequest) -> OrderEvent:
        raise NotImplementedError("Kiwoom broker not wired")

    async def cancel_order(self, order_id: str, symbol: str = "", qty: int | None = None) -> bool:
        return False

    async def cancel_pending(self, symbol: str | None = None) -> list[str]:
        return []


BrokerRegistry.register("kiwoom_kr_spot", KiwoomBrokerAdapter)
BrokerRegistry.register("kiwoom_kr_futures", KiwoomBrokerAdapter)
