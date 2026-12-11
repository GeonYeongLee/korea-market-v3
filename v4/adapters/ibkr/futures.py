"""IBKR CME futures broker + feed (core ports, InstrumentSpec-injected)."""
from __future__ import annotations

import logging
import socket
import threading
from collections.abc import Callable
from datetime import date, datetime
from typing import Any

from v4.adapters.common._broker_common import emit_order_event
from v4.adapters.common._futures_ledger import (
    apply_futures_fill,
    cme_contract_spec,
    compute_futures_balance,
    update_futures_mtm,
)
from v4.adapters.ibkr.session import IbkrSession
from v4.core.assets import FuturesContractSpec, RoundingMode
from v4.core.models import (
    AccountBalance,
    ExecutionMode,
    MinuteBar,
    OrderEvent,
    OrderRequest,
    OrderSide,
    OrderStatus,
    Position,
    RemotePositionSummary,
    TickEvent,
    TradeRecord,
)
from v4.core.ports import BrokerCapabilities, ExecutionCallback, IBrokerPort, IClock, IPositionStore
from v4.core.rules.cme_futures import CmeFuturesPolicy, FixedTickFuturesMarketRules

logger = logging.getLogger("korea_market.v4.adapters.ibkr.futures")
_POLICY = CmeFuturesPolicy(); _RULES = FixedTickFuturesMarketRules()


def compute_reconnect_delay(attempt: int, base_sec: float = 2.0, cap_sec: float = 60.0) -> float:
    return float(min(cap_sec, base_sec * (2 ** max(0, attempt))))


def _round_cme(price: float, side: str = "BUY") -> float:
    return _RULES.round_price(float(price), side=side, mode=RoundingMode.ADVERSE)


def _parse_cme_symbol(symbol: str) -> tuple[str, str]:
    from v4.adapters.ibkr.symbols import parse_cme_symbol

    return parse_cme_symbol(symbol)


def _contract_to_symbol(contract: Any) -> str:
    from v4.adapters.ibkr.symbols import contract_to_symbol

    return contract_to_symbol(contract)


class IbkrFuturesBrokerAdapter(IBrokerPort):
    """IBKR TWS CME futures broker (session-shared, account-filtered)."""

    def __init__(
        self,
        profile: Any = None,
        *,
        host: str = "127.0.0.1",
        port: int = 7497,
        client_id: int = 12,
        account: str = "",
        initial_capital: float = 50_000.0,
        clock: IClock | None = None,
        ib_factory: Callable[[], Any] | None = None,
        contract_builder: Callable[[str], Any] | None = None,
        contract_spec: FuturesContractSpec | None = None,
        fill_timeout_sec: float = 2.0,
        fill_poll_sec: float = 0.1,
        session: IbkrSession | None = None,
    ) -> None:
        self._account_id = str(getattr(profile, "account_id", "ibkr_us_futures") or "ibkr_us_futures")
        self.account = str(account or getattr(profile, "account_no", "") or "")
        self.host = str(getattr(profile, "host", None) or host)
        self.port = int(getattr(profile, "port", None) or port)
        self.client_id = int(getattr(profile, "client_id", client_id) if getattr(profile, "client_id", None) is not None else client_id)
        self.initial_capital = float(initial_capital)
        from v4.adapters.ibkr.clock import IbkrWallClock

        self.clock = clock or IbkrWallClock()
        self._ib_factory = ib_factory
        self._contract_builder = contract_builder
        self._contract_spec = contract_spec
        self.fill_timeout_sec = float(fill_timeout_sec)
        self.fill_poll_sec = float(fill_poll_sec)
        self._session = session or IbkrSession.acquire(self.host, self.port, self.client_id, ib_factory=ib_factory)
        self._lock = threading.RLock()
        self._callbacks: list[ExecutionCallback] = []
        self._positions: dict[str, Position] = {}
        self._pending_orders: dict[str, OrderEvent] = {}
        self._trades_by_id: dict[str, Any] = {}
        self._qualified_contracts: dict[str, Any] = {}
        self._completed_trades: list[TradeRecord] = []
        self._latest_prices: dict[str, float] = {}
        self._cash: float = float(initial_capital)
        self._realized_pnl: float = 0.0
        self._order_seq: int = 1
        self._trade_seq: int = 1
        self._killed: bool = False
        self._last_reconcile_ok: bool = True
        self._last_sync_orders_ok: bool = True
        self._started = False

    @property
    def _ib(self) -> Any:
        return self._session.ib

    @property
    def is_simulated(self) -> bool:
        return False

    @property
    def broker_name(self) -> str:
        return "IBKR_PAPER" if self.port in (7497, 4002) else "IBKR_LIVE"

    @property
    def account_id(self) -> str:
        return self._account_id

    def capabilities(self) -> BrokerCapabilities:
        return BrokerCapabilities(
            supports_native_stop=True, supports_modify_stop=True, supports_oco=True,
            supports_limit_tp=True, supports_shorting=True, supports_extended_hours=True,
        )

    @property
    def last_reconcile_ok(self) -> bool:
        return self._last_reconcile_ok

    @property
    def last_sync_orders_ok(self) -> bool:
        return self._last_sync_orders_ok

    @property
    def realized_pnl(self) -> float:
        return self._realized_pnl

    async def start(self) -> None:
        if self._started:
            return
        self._started = True
        await self._session.ensure_connected()

    async def stop(self) -> None:
        if not self._started:
            return
        self._started = False
        self._session.release()


    def resolve_contract(self, symbol_root: str, as_of: Any | None = None) -> tuple[str, str]:
        as_date = as_of.date() if isinstance(as_of, datetime) else as_of
        return _POLICY.resolve_front_month(symbol_root, as_of=as_date or date.today(), year_digits=1)

    def resolve_symbol(self, root: str, as_of: date | None = None) -> tuple[str, str]:
        return self.resolve_contract(root, as_of=as_of)

    def contract_spec(self, symbol: str) -> tuple[float, float]:
        return cme_contract_spec(symbol, contract_spec=self._contract_spec)

    def on_execution_event(self, cb: ExecutionCallback) -> None:
        self._callbacks.append(cb)

    def set_execution_mode(self, mode: ExecutionMode) -> None:
        return None

    def get_positions(self) -> dict[str, Position]:
        with self._lock:
            return dict(self._positions)

    def get_position(self, symbol: str) -> Position | None:
        with self._lock:
            return self._positions.get(symbol)

    def get_pending_orders(self) -> list[OrderEvent]:
        with self._lock:
            return list(self._pending_orders.values())

    def get_completed_trades(self) -> list[TradeRecord]:
        with self._lock:
            return list(self._completed_trades)

    def get_balance(self) -> AccountBalance:
        with self._lock:
            return compute_futures_balance(self._cash, self.initial_capital, self._positions)


    def on_bar(self, bar: MinuteBar) -> None:
        with self._lock:
            update_futures_mtm(self._positions, self._latest_prices, bar.symbol, bar.close, high=bar.high, low=bar.low, contract_spec=self._contract_spec)

    def on_tick(self, tick: TickEvent) -> None:
        with self._lock:
            update_futures_mtm(self._positions, self._latest_prices, tick.symbol, tick.price, contract_spec=self._contract_spec)


    def _build_contract(self, symbol: str) -> Any:
        if symbol in self._qualified_contracts:
            return self._qualified_contracts[symbol]
        from v4.adapters.ibkr.contracts import build_contract

        return build_contract(symbol, contract_builder=self._contract_builder, ib_factory=self._ib_factory)

    async def _qualify_contract(self, symbol: str) -> Any:
        from v4.adapters.ibkr.qualify import qualify_contract

        return await qualify_contract(self, symbol)

    def _build_ib_order(self, req: OrderRequest) -> Any:
        from v4.adapters.ibkr.contracts import build_ib_order

        return build_ib_order(req, ib_factory=self._ib_factory)

    def _is_futures_contract(self, contract: Any) -> bool:
        from v4.adapters.ibkr.qualify import is_futures_contract

        return is_futures_contract(contract)

    def _account_matches(self, row: Any) -> bool:
        from v4.adapters.ibkr.qualify import account_matches

        return account_matches(self.account, row)

    async def query_remote_positions(self) -> RemotePositionSummary:
        from v4.adapters.ibkr.state import query_remote

        return await query_remote(self)

    async def reconcile_positions(self, position_store: IPositionStore | None = None) -> dict[str, Position]:
        from v4.adapters.ibkr.state import reconcile

        return await reconcile(self, position_store)

    def _find_open_trades(self) -> tuple[bool, list[Any]]:
        ib = self._ib
        if ib is None:
            return False, []
        try:
            return True, list(ib.openTrades())
        except Exception as exc:
            logger.warning("IBKR openTrades() query failed: %s", exc)
            return False, []

    async def is_order_still_open(self, order_id: str, symbol: str = "") -> tuple[bool, bool]:
        ok, trades = self._find_open_trades()
        if not ok:
            return False, True
        open_ids = {str(getattr(getattr(t, "order", None), "orderId", "")) for t in trades}
        return True, (order_id in open_ids)

    def _lookup_fill_tuple(self, order_id: str) -> tuple[float, int] | None:
        from v4.adapters.ibkr.state import lookup_fill_tuple

        return lookup_fill_tuple(self, order_id)

    async def lookup_order_fill(self, order_id: str, symbol: str = "") -> OrderEvent | None:
        if not order_id:
            return None
        hit = self._lookup_fill_tuple(order_id)
        if hit is None:
            return None
        px, qty = hit
        return OrderEvent(order_id=order_id, symbol=symbol, side=OrderSide.BUY, status=OrderStatus.FILLED, filled_price=float(px), filled_quantity=int(qty), dt=self.clock.now())

    def record_external_fill(
        self, order_id: str, req: OrderRequest, fill_px: float, dt: datetime, fill_qty: int | None = None
    ) -> OrderEvent:
        with self._lock:
            ev, self._cash, self._realized_pnl, self._trade_seq = apply_futures_fill(
                self._positions, self._completed_trades, self._cash, self._realized_pnl,
                self._trade_seq, order_id, req, fill_px, dt, fill_qty=fill_qty, contract_spec=self._contract_spec,
            )
        emit_order_event(self._callbacks, ev, logger)
        return ev

    async def submit_order(self, req: OrderRequest) -> OrderEvent:
        from v4.adapters.ibkr.orders import submit_with_fill_poll

        return await submit_with_fill_poll(self, req)

    async def cancel_order(self, order_id: str, symbol: str = "", qty: int | None = None) -> bool:
        from v4.adapters.ibkr.orders import cancel_with_poll

        return await cancel_with_poll(self, order_id, symbol=symbol, qty=qty)

    async def cancel_pending(self, symbol: str | None = None) -> list[str]:
        cancelled: list[str] = []
        for oid, ev in list(self._pending_orders.items()):
            if symbol is not None and ev.symbol != symbol:
                continue
            if await self.cancel_order(oid, symbol=ev.symbol, qty=ev.unfilled_quantity or ev.requested_quantity):
                cancelled.append(oid)
        return cancelled

    async def sync_open_orders(self) -> list[OrderEvent]:
        from v4.adapters.ibkr.state import sync_open

        return await sync_open(self)

    async def emergency_kill_switch(self, reason: str = "EMERGENCY_KILL_SWITCH") -> dict[str, Any]:
        from v4.adapters.ibkr.kill_switch import emergency_kill_switch_for_broker

        return await emergency_kill_switch_for_broker(self, reason)

    async def check_connectivity(self) -> tuple[bool, str]:
        try:
            with socket.create_connection((self.host, self.port), timeout=2.0):
                pass
            return True, f"{self.broker_name} TWS {self.host}:{self.port} reachable"
        except Exception as exc:
            return False, f"{self.broker_name} TWS {self.host}:{self.port} unreachable ({exc})"
