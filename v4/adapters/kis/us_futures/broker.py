"""KIS overseas futures broker (core IBrokerPort, OTFM* via KisRestClient)."""
from __future__ import annotations

import logging
import threading
from datetime import date, datetime
from typing import Any

from v4.adapters.common._broker_common import (
    emit_order_event,
    update_position_mtm,
)
from v4.adapters.common._futures_ledger import (
    apply_futures_fill,
    cme_contract_spec,
    compute_futures_balance,
)
from v4.adapters.kis.us_futures.client import KisUsFuturesClient
from v4.core.assets import FuturesContractSpec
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
from v4.core.registry import BrokerRegistry
from v4.core.rules.cme_futures import CmeFuturesPolicy

logger = logging.getLogger("korea_market.v4.adapters.kis.us_futures.broker")
_POLICY = CmeFuturesPolicy()


class _WallClock(IClock):
    def now(self) -> datetime:
        return datetime.now().astimezone()

    def sync_time(self, dt: datetime) -> None:
        return None

    async def sleep(self, seconds: float) -> None:
        import asyncio

        await asyncio.sleep(seconds)


class KisUsFuturesBroker(IBrokerPort):
    """KIS overseas CME futures broker; dry_run mode simulates locally."""

    def __init__(
        self,
        profile: Any = None,
        *,
        client: KisUsFuturesClient | None = None,
        clock: IClock | None = None,
        initial_capital: float = 50_000.0,
        dry_run: bool = True,
        contract_spec: FuturesContractSpec | None = None,
        account_id: str = "kis_us_futures",
    ) -> None:
        self._account_id = str(getattr(profile, "account_id", account_id) or account_id)
        rest = getattr(profile, "_rest_client", None)
        if client is None:
            if rest is None:
                raise ValueError("KisUsFuturesBroker requires a profile with a KisRestClient or an explicit client")
            client = KisUsFuturesClient(rest)
        self.client = client
        self.clock = clock or _WallClock()
        self.initial_capital = float(initial_capital)
        self.dry_run = bool(dry_run)
        self._contract_spec = contract_spec
        self._lock = threading.RLock()
        self._callbacks: list[ExecutionCallback] = []
        self._positions: dict[str, Position] = {}
        self._pending_orders: dict[str, OrderEvent] = {}
        self._order_dates: dict[str, str] = {}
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
    def is_simulated(self) -> bool:
        return self.dry_run

    @property
    def broker_name(self) -> str:
        return "KIS_DRY_RUN" if self.dry_run else "KIS_REAL"

    @property
    def account_id(self) -> str:
        return self._account_id

    def capabilities(self) -> BrokerCapabilities:
        return BrokerCapabilities(
            supports_native_stop=True, supports_modify_stop=False, supports_oco=False,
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

    def resolve_contract(self, symbol_root: str, as_of: Any | None = None) -> tuple[str, str]:
        as_date = as_of.date() if isinstance(as_of, datetime) else as_of
        return self.client.resolve_symbol(symbol_root, as_of=as_date)

    def resolve_symbol(self, root: str, as_of: date | None = None) -> tuple[str, str]:
        return self.resolve_contract(root, as_of=as_of)

    def contract_spec(self, symbol: str) -> tuple[float, float]:
        return cme_contract_spec(symbol, contract_spec=self._contract_spec)

    async def start(self) -> None:
        self._started = True

    async def stop(self) -> None:
        self._started = False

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

    def _update_mtm(self, symbol: str, price: float, high=None, low=None) -> None:
        self._latest_prices[symbol] = price
        update_position_mtm(self._positions, symbol, price, high=high, low=low)
        if symbol.upper() in ("NQ", "MNQ"):
            for pos_sym in list(self._positions.keys()):
                if pos_sym != symbol and pos_sym.upper().startswith(("NQ", "MNQ")):
                    self._latest_prices[pos_sym] = price
                    update_position_mtm(self._positions, pos_sym, price, high=high, low=low)

    def on_bar(self, bar: MinuteBar) -> None:
        with self._lock:
            self._update_mtm(bar.symbol, bar.close, high=bar.high, low=bar.low)

    def on_tick(self, tick: TickEvent) -> None:
        with self._lock:
            self._update_mtm(tick.symbol, tick.price)

    def _apply_local_fill(self, oid: str, req: OrderRequest, fill_px: float, dt: datetime, fill_qty: int | None = None) -> OrderEvent:
        with self._lock:
            ev, self._cash, self._realized_pnl, self._trade_seq = apply_futures_fill(
                self._positions, self._completed_trades, self._cash, self._realized_pnl,
                self._trade_seq, oid, req, fill_px, dt, fill_qty=fill_qty, contract_spec=self._contract_spec,
            )
        emit_order_event(self._callbacks, ev, logger)
        return ev

    def record_external_fill(
        self, order_id: str, req: OrderRequest, fill_px: float, dt: datetime, fill_qty: int | None = None
    ) -> OrderEvent:
        return self._apply_local_fill(order_id, req, fill_px, dt, fill_qty=fill_qty)

    async def query_remote_positions(self) -> RemotePositionSummary:
        from v4.adapters.kis.us_futures.state import query_remote

        return await query_remote(self)

    async def is_order_still_open(self, order_id: str, symbol: str = "") -> tuple[bool, bool]:
        if self.dry_run:
            with self._lock:
                return True, any(ev.order_id == order_id for ev in self._pending_orders.values())
        try:
            rows = await self.client.inquire_daily_orders(open_only=True)
        except Exception:
            return False, True
        open_ids = {str(r.get("odno") or r.get("ODNO") or "").strip() for r in rows}
        return True, (order_id in open_ids)

    async def lookup_order_fill(self, order_id: str, symbol: str = "") -> OrderEvent | None:
        for trade in self._completed_trades:
            if str(getattr(trade, "order_id", "")) == order_id:
                return OrderEvent(order_id=order_id, symbol=trade.symbol, side=OrderSide.BUY if trade.side == "LONG" else OrderSide.SELL, status=OrderStatus.FILLED, filled_price=trade.exit_price, filled_quantity=trade.quantity, dt=trade.exit_dt)
        return None

    async def reconcile_positions(self, position_store: IPositionStore | None = None) -> dict[str, Position]:
        from v4.adapters.kis.us_futures.state import reconcile

        return await reconcile(self, position_store)

    async def submit_order(self, req: OrderRequest) -> OrderEvent:
        from v4.adapters.kis.us_futures.orders_exec import submit_order_for_broker

        return await submit_order_for_broker(self, req)

    async def cancel_order(self, order_id: str, symbol: str = "", qty: int | None = None) -> bool:
        from v4.adapters.kis.us_futures.orders_exec import cancel_order_for_broker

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
        if self.dry_run:
            self._last_sync_orders_ok = True
            return list(self._pending_orders.values())
        try:
            rows = await self.client.inquire_daily_orders(open_only=True)
        except Exception:
            self._last_sync_orders_ok = False
            return list(self._pending_orders.values())
        self._last_sync_orders_ok = True
        events: list[OrderEvent] = []
        with self._lock:
            self._pending_orders.clear()
            for r in rows:
                odno = str(r.get("odno") or r.get("ODNO") or "").strip()
                sym = str(r.get("ovrs_futr_fx_pdno") or r.get("OVRS_FUTR_FX_PDNO") or "").strip()
                if not odno or not sym:
                    continue
                ord_dt = str(r.get("ord_dt") or r.get("ORD_DT") or "").strip()
                if ord_dt:
                    self._order_dates[odno] = ord_dt
                sll_buy = str(r.get("sll_buy_dvsn_cd") or r.get("SLL_BUY_DVSN_CD") or "").strip()
                side = OrderSide.BUY if sll_buy == "02" else OrderSide.SELL
                rem_qty = int(float(r.get("nccs_qty") or r.get("NCCS_QTY") or r.get("fm_ord_qty") or r.get("FM_ORD_QTY") or 0))
                ev = OrderEvent(
                    order_id=odno, symbol=sym, side=side, status=OrderStatus.PENDING,
                    unfilled_quantity=rem_qty, requested_quantity=rem_qty, dt=self.clock.now(),
                )
                self._pending_orders[odno] = ev
                events.append(ev)
        return events

    async def emergency_kill_switch(self, reason: str = "EMERGENCY_KILL_SWITCH") -> dict[str, Any]:
        from v4.adapters.kis.us_futures.kill_switch import emergency_kill_switch_for_broker

        return await emergency_kill_switch_for_broker(self, reason)

    async def check_connectivity(self) -> tuple[bool, str]:
        res = await self.client.inquire_margin()
        ok = str(res.get("rt_cd", "")) == "0"
        return ok, f"OTFM1411R rt_cd={res.get('rt_cd')} msg={res.get('msg1', '')}"


KisFuturesLiveBrokerAdapter = KisUsFuturesBroker
BrokerRegistry.register("kis_us_futures", KisUsFuturesBroker)
