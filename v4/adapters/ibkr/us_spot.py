"""IBKR US equity spot broker + feed (core ports, session-shared)."""
from __future__ import annotations

import asyncio
import logging
import socket
import threading
from collections.abc import Callable
from datetime import datetime
from types import SimpleNamespace
from typing import Any

import pandas as pd

from v4.adapters.common._broker_common import (
    emit_order_event,
    update_position_mtm,
)
from v4.adapters.ibkr._client import import_ibkr_module
from v4.adapters.ibkr.session import IbkrSession
from v4.core.assets import RoundingMode
from v4.core.models import (
    AccountBalance,
    ExecutionMode,
    MinuteBar,
    OrderEvent,
    OrderRequest,
    OrderSide,
    OrderStatus,
    OrderType,
    Position,
    RemotePositionSummary,
    TickEvent,
    TradeRecord,
)
from v4.core.ports import BrokerCapabilities, ExecutionCallback, IBrokerPort, IClock, IPositionStore
from v4.core.rules.us_equity import UsEquityMarketRules

logger = logging.getLogger("korea_market.v4.adapters.ibkr.us_spot")
_RULES = UsEquityMarketRules(); _ET = None

def _et_zone():
    global _ET
    if _ET is None:
        from zoneinfo import ZoneInfo

        _ET = ZoneInfo("US/Eastern")
    return _ET

def compute_reconnect_delay(attempt: int, base_sec: float = 2.0, cap_sec: float = 60.0) -> float:
    return float(min(cap_sec, base_sec * (2 ** max(0, attempt))))

class _WallClock(IClock):
    def now(self) -> datetime:
        return datetime.now().astimezone()

    def sync_time(self, dt: datetime) -> None:
        return None

    async def sleep(self, seconds: float) -> None:
        await asyncio.sleep(seconds)

def _bar_to_minute_bar(symbol: str, bar: Any, source: str = "IBKR_TWS") -> MinuteBar:
    raw = bar.date
    if isinstance(raw, (int, float)):
        dt_utc = pd.Timestamp(float(raw), unit="s", tz="UTC")
    elif isinstance(raw, str):
        s = raw.strip()
        try:
            float(s)
            dt_utc = pd.Timestamp(float(s), unit="s", tz="UTC")
        except ValueError:
            parts = s.rsplit(" ", 1)
            if len(parts) == 2 and parts[1] in ("UTC", "EST", "EDT", "KST", "GMT"):
                tz_map = {"EST": "US/Eastern", "EDT": "US/Eastern", "KST": "Asia/Seoul"}
                dt_utc = pd.Timestamp(parts[0].strip()).tz_localize(tz_map.get(parts[1], parts[1])).tz_convert("UTC")
            else:
                ts = pd.Timestamp(s)
                dt_utc = ts.tz_localize("UTC") if ts.tzinfo is None else ts.tz_convert("UTC")
    else:
        ts = pd.Timestamp(raw)
        dt_utc = ts.tz_localize("UTC") if ts.tzinfo is None else ts.tz_convert("UTC")
    return MinuteBar(
        symbol=symbol, dt=dt_utc.tz_convert(_et_zone()).to_pydatetime(),
        open=float(bar.open), high=float(bar.high), low=float(bar.low), close=float(bar.close),
        volume=int(max(0, float(getattr(bar, "volume", 0) or 0))), source=source,
    )

class IbkrUsSpotBroker(IBrokerPort):
    """IBKR US equity spot broker (session-shared, account-filtered)."""

    def __init__(
        self, profile: Any = None, *, host: str = "127.0.0.1", port: int = 7497,
        client_id: int = 13, account: str = "", initial_capital: float = 10_000.0,
        clock: IClock | None = None, ib_factory: Callable[[], Any] | None = None,
        fill_timeout_sec: float = 2.0, fill_poll_sec: float = 0.1, session: IbkrSession | None = None,
    ) -> None:
        self._account_id = str(getattr(profile, "account_id", "ibkr_us_spot") or "ibkr_us_spot")
        self.account = str(account or getattr(profile, "account_no", "") or "")
        self.host = str(getattr(profile, "host", None) or host)
        self.port = int(getattr(profile, "port", None) or port)
        _cid = getattr(profile, "client_id", None)
        self.client_id = int(_cid if _cid is not None else client_id)
        self.initial_capital = float(initial_capital)
        self.clock = clock or _WallClock()
        self._ib_factory = ib_factory
        self.fill_timeout_sec = float(fill_timeout_sec)
        self.fill_poll_sec = float(fill_poll_sec)
        self._session = session or IbkrSession.acquire(self.host, self.port, self.client_id, ib_factory=ib_factory)
        self._lock = threading.RLock(); self._callbacks: list[ExecutionCallback] = []
        self._positions: dict[str, Position] = {}; self._pending_orders: dict[str, OrderEvent] = {}
        self._trades_by_id: dict[str, Any] = {}; self._completed_trades: list[TradeRecord] = []
        self._latest_prices: dict[str, float] = {}; self._cash: float = float(initial_capital)
        self._realized_pnl: float = 0.0; self._order_seq: int = 1; self._trade_seq: int = 1
        self._killed: bool = False; self._last_reconcile_ok: bool = True; self._last_sync_orders_ok: bool = True; self._started = False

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
        return BrokerCapabilities(supports_native_stop=True, supports_modify_stop=True, supports_oco=True, supports_limit_tp=True, supports_shorting=False, supports_extended_hours=True)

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
        return symbol_root, ""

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
            unrealized = sum(p.direction * (p.current_price - p.avg_price) * p.quantity * p.contract_multiplier for p in self._positions.values())
            return AccountBalance(total_equity=self._cash + unrealized, cash=self._cash, positions=dict(self._positions), initial_capital=self.initial_capital)

    def on_bar(self, bar: MinuteBar) -> None:
        with self._lock:
            self._latest_prices[bar.symbol] = bar.close
            update_position_mtm(self._positions, bar.symbol, bar.close, high=bar.high, low=bar.low)

    def on_tick(self, tick: TickEvent) -> None:
        with self._lock:
            self._latest_prices[tick.symbol] = tick.price
            update_position_mtm(self._positions, tick.symbol, tick.price)

    def _build_stock(self, symbol: str) -> Any:
        mod = import_ibkr_module()
        return mod.Stock(symbol, "SMART", "USD")

    def _build_ib_order(self, req: OrderRequest) -> Any:
        action = "BUY" if req.side == OrderSide.BUY else "SELL"
        qty = int(req.quantity)
        try:
            mod = import_ibkr_module()
            if req.order_type == OrderType.MARKET:
                return mod.MarketOrder(action, qty, tif="DAY")
            if req.order_type == OrderType.LIMIT:
                px = _RULES.round_price(float(req.price or 0.0), side=req.side.value, mode=RoundingMode.PASSIVE)
                return mod.LimitOrder(action, qty, px, tif="DAY", outsideRth=True)
            if req.order_type == OrderType.STOP:
                px = _RULES.round_price(float(req.stop_price or req.price or 0.0), side=req.side.value, mode=RoundingMode.ADVERSE)
                return mod.StopOrder(action, qty, px, tif="DAY", outsideRth=True)
            if req.order_type == OrderType.STOP_LIMIT:
                stop_px = _RULES.round_price(float(req.stop_price or req.price or 0.0), req.side.value, mode=RoundingMode.ADVERSE)
                lim_px = _RULES.round_price(float(req.price or stop_px), req.side.value, mode=RoundingMode.ADVERSE)
                return mod.StopLimitOrder(action, qty, lim_px, stop_px, tif="DAY", outsideRth=True)
            return mod.LimitOrder(action, qty, _RULES.round_price(float(req.price or 0.0), req.side.value, mode=RoundingMode.PASSIVE), tif="DAY", outsideRth=True)
        except ImportError:
            if self._ib_factory is not None:
                return SimpleNamespace(action=action, totalQuantity=qty, orderType=req.order_type.value, tif="DAY", outsideRth=True, ocaGroup=req.oco_group or "", ocaType=1 if req.oco_group else 0)
            raise

    def _is_stock_contract(self, contract: Any) -> bool:
        sec = str(getattr(contract, "secType", "") or "").upper()
        if sec:
            return sec == "STK"
        sym = str(getattr(contract, "symbol", "") or "").strip().upper()
        return bool(sym) and sym not in ("NQ", "MNQ")

    def _account_matches(self, row: Any) -> bool:
        if not self.account:
            return True
        acct = str(getattr(row, "account", "") or "")
        return (not acct) or acct == self.account

    async def query_remote_positions(self) -> RemotePositionSummary:
        from v4.adapters.ibkr.us_spot_state import query_remote
        return await query_remote(self)

    async def reconcile_positions(self, position_store: IPositionStore | None = None) -> dict[str, Position]:
        from v4.adapters.ibkr.us_spot_state import reconcile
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
        from v4.adapters.ibkr.us_spot_state import lookup_fill_tuple
        return lookup_fill_tuple(self, order_id)

    async def lookup_order_fill(self, order_id: str, symbol: str = "") -> OrderEvent | None:
        hit = self._lookup_fill_tuple(order_id)
        if hit is None:
            return None
        px, qty = hit
        return OrderEvent(order_id=order_id, symbol=symbol, side=OrderSide.BUY, status=OrderStatus.FILLED, filled_price=float(px), filled_quantity=int(qty), dt=self.clock.now())

    def record_external_fill(
        self, order_id: str, req: OrderRequest, fill_px: float, dt: datetime, fill_qty: int | None = None
    ) -> OrderEvent:
        from v4.adapters.common._futures_ledger import apply_futures_fill
        with self._lock:
            ev, self._cash, self._realized_pnl, self._trade_seq = apply_futures_fill(
                self._positions, self._completed_trades, self._cash, self._realized_pnl,
                self._trade_seq, order_id, req, fill_px, dt, fill_qty=fill_qty, contract_spec=None,
            )
        emit_order_event(self._callbacks, ev, logger)
        return ev

    async def submit_order(self, req: OrderRequest) -> OrderEvent:
        from v4.adapters.ibkr.us_spot_orders import submit_order_for_broker
        return await submit_order_for_broker(self, req)

    async def cancel_order(self, order_id: str, symbol: str = "", qty: int | None = None) -> bool:
        from v4.adapters.ibkr.us_spot_orders import cancel_order_for_broker
        return await cancel_order_for_broker(self, order_id, symbol=symbol, qty=qty)

    async def cancel_pending(self, symbol: str | None = None) -> list[str]:
        cancelled: list[str] = []
        for oid, ev in list(self._pending_orders.items()):
            if symbol is not None and ev.symbol != symbol:
                continue
            if await self.cancel_order(oid, symbol=ev.symbol, qty=ev.unfilled_quantity or ev.requested_quantity):
                cancelled.append(oid)
        return cancelled

    async def sync_open_orders(self) -> list[OrderEvent]:
        from v4.adapters.ibkr.us_spot_state import sync_open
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
