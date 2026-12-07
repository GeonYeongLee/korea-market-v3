"""
IBKR TWS CME Futures Execution Broker Adapter (`IFuturesBrokerPort`).

Supports both IBKR Paper Trading (`port=7497`, default) and IBKR Live (`port=7496`)
via `ib_insync` (or injected `ib_factory` for deterministic unit testing).
"""
from __future__ import annotations

import logging
import re
import socket
import threading
from datetime import date, datetime
from types import SimpleNamespace
from typing import Any, Callable, Dict, List, Optional, Tuple

from v4.adapters._broker_common import emit_order_event, make_reject_event
from v4.adapters._futures_ledger import (
    apply_futures_fill,
    cme_contract_spec,
    compute_futures_balance,
    update_futures_mtm,
)
from v4.adapters.ibkr._client import import_ibkr_module
from v4.adapters.ibkr.feed import resolve_cme_front_month
from v4.interfaces import ExecutionCallback, IClock, IPositionStore
from v4.models import (
    AccountBalance,
    ExecutionMode,
    MinuteBar,
    OrderEvent,
    OrderRequest,
    OrderSide,
    OrderStatus,
    OrderType,
    Position,
    TickEvent,
    TradeRecord,
)
from v4.nq.models import round_cme_tick
from v4.nq.ports import IFuturesBrokerPort, RemotePositionSummary

logger = logging.getLogger("korea_market.v4.adapters.ibkr.broker")

_MONTH_CODE_MAP = {"H": "03", "M": "06", "U": "09", "Z": "12"}
_MONTH_NUM_TO_CODE = {v: k for k, v in _MONTH_CODE_MAP.items()}
_CME_SYM_RE = re.compile(r"^(MNQ|NQ)([HMUZ])(\d{1,2})$", re.IGNORECASE)


class _IbkrWallClock(IClock):
    def now(self) -> datetime:
        return datetime.now().astimezone()

    def sync_time(self, dt: datetime) -> None:
        return None

    async def sleep(self, seconds: float) -> None:
        import asyncio
        await asyncio.sleep(seconds)


def _parse_cme_symbol(symbol: str) -> Tuple[str, str]:
    """Parses `NQZ6`, `NQZ26`, `MNQH7`, or fallback -> `(root, YYYYMM)`."""
    clean = symbol.strip().upper()
    m = _CME_SYM_RE.match(clean)
    if m:
        root = m.group(1)
        m_num = _MONTH_CODE_MAP[m.group(2)]
        y_str = m.group(3)
        if len(y_str) == 1:
            base_year = date.today().year
            decade = (base_year // 10) * 10
            yr = decade + int(y_str)
            if yr < base_year - 2:
                yr += 10
        else:
            yr = 2000 + int(y_str)
        return root, f"{yr}{m_num}"
    root = "MNQ" if clean.startswith("MNQ") else "NQ"
    _, ym = resolve_cme_front_month(root, year_digits=1)
    return root, ym


def _contract_to_symbol(contract: Any) -> str:
    local_sym = str(getattr(contract, "localSymbol", "") or "").strip()
    if local_sym:
        return local_sym
    root = str(getattr(contract, "symbol", "") or "NQ").strip().upper()
    ym = str(getattr(contract, "lastTradeDateOrContractMonth", "") or "").strip()
    if len(ym) >= 6:
        code = _MONTH_NUM_TO_CODE.get(ym[4:6], "")
        yr1 = ym[3]
        if code:
            return f"{root}{code}{yr1}"
    sym, _ = resolve_cme_front_month(root, year_digits=1)
    return sym


class IbkrFuturesBrokerAdapter(IFuturesBrokerPort):
    """Canonical `IFuturesBrokerPort` routing CME NQ/MNQ orders to IBKR TWS."""

    def __init__(
        self,
        host: str = "127.0.0.1",
        port: int = 7497,
        client_id: int = 12,
        initial_capital: float = 50_000.0,
        clock: Optional[IClock] = None,
        ib_factory: Optional[Callable[[], Any]] = None,
        contract_builder: Optional[Callable[[str], Any]] = None,
        fill_timeout_sec: float = 2.0,
        fill_poll_sec: float = 0.1,
    ) -> None:
        self.host = host
        self.port = int(port)
        self.client_id = int(client_id)
        self.initial_capital = float(initial_capital)
        self.clock = clock or _IbkrWallClock()
        self._ib_factory = ib_factory
        self._contract_builder = contract_builder
        self.fill_timeout_sec = float(fill_timeout_sec)
        self.fill_poll_sec = float(fill_poll_sec)

        self._ib: Any = None
        self._lock = threading.RLock()
        self._callbacks: List[ExecutionCallback] = []
        self._positions: Dict[str, Position] = {}
        self._pending_orders: Dict[str, OrderEvent] = {}
        self._trades_by_id: Dict[str, Any] = {}
        self._qualified_contracts: Dict[str, Any] = {}
        self._completed_trades: List[TradeRecord] = []
        self._latest_prices: Dict[str, float] = {}
        self._cash: float = float(initial_capital)
        self._realized_pnl: float = 0.0
        self._order_seq: int = 1
        self._trade_seq: int = 1
        self._killed: bool = False
        self._last_reconcile_ok: bool = True
        self._last_sync_orders_ok: bool = True

    @property
    def is_simulated(self) -> bool:
        return False

    @property
    def broker_name(self) -> str:
        return "IBKR_PAPER" if self.port == 7497 else "IBKR_LIVE"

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
        if self._ib is None:
            if self._ib_factory is not None:
                self._ib = self._ib_factory()
            else:
                self._ib = import_ibkr_module().IB()
        if hasattr(self._ib, "isConnected") and not self._ib.isConnected():
            await self._ib.connectAsync(self.host, self.port, clientId=self.client_id, timeout=10.0)
        logger.info("IbkrFuturesBrokerAdapter connected (%s @ %s:%d, clientId=%d)", self.broker_name, self.host, self.port, self.client_id)

    async def stop(self) -> None:
        if self._ib is not None:
            try:
                if not hasattr(self._ib, "isConnected") or self._ib.isConnected():
                    self._ib.disconnect()
            except Exception as exc:
                logger.warning("IBKR broker disconnect warning: %s", exc)

    def resolve_symbol(self, root: str, as_of: Optional[date] = None) -> Tuple[str, str]:
        return resolve_cme_front_month(root, as_of=as_of, year_digits=1)

    def contract_spec(self, symbol: str) -> Tuple[float, float]:
        return cme_contract_spec(symbol)

    def on_execution_event(self, cb: ExecutionCallback) -> None:
        self._callbacks.append(cb)

    def set_execution_mode(self, mode: ExecutionMode) -> None:
        return None

    def get_positions(self) -> Dict[str, Position]:
        with self._lock:
            return dict(self._positions)

    def get_position(self, symbol: str) -> Optional[Position]:
        with self._lock:
            return self._positions.get(symbol)

    def get_pending_orders(self) -> List[OrderEvent]:
        with self._lock:
            return list(self._pending_orders.values())

    def get_completed_trades(self) -> List[TradeRecord]:
        with self._lock:
            return list(self._completed_trades)

    def get_balance(self) -> AccountBalance:
        with self._lock:
            return compute_futures_balance(self._cash, self.initial_capital, self._positions)

    def on_bar(self, bar: MinuteBar) -> None:
        with self._lock:
            update_futures_mtm(self._positions, self._latest_prices, bar.symbol, bar.close, high=bar.high, low=bar.low)

    def on_tick(self, tick: TickEvent) -> None:
        with self._lock:
            update_futures_mtm(self._positions, self._latest_prices, tick.symbol, tick.price)

    def _build_contract(self, symbol: str) -> Any:
        if symbol in self._qualified_contracts:
            return self._qualified_contracts[symbol]
        if self._contract_builder is not None:
            return self._contract_builder(symbol)
        root, ym = _parse_cme_symbol(symbol)
        try:
            mod = import_ibkr_module()
            return mod.Future(symbol=root, lastTradeDateOrContractMonth=ym, exchange="CME", currency="USD", localSymbol=symbol)
        except ImportError:
            if self._ib_factory is not None:
                return SimpleNamespace(symbol=root, lastTradeDateOrContractMonth=ym, exchange="CME", currency="USD", localSymbol=symbol)
            raise

    async def _qualify_contract(self, symbol: str) -> Any:
        contract = self._build_contract(symbol)
        if symbol not in self._qualified_contracts and self._ib is not None and hasattr(self._ib, "qualifyContractsAsync"):
            try:
                res = await self._ib.qualifyContractsAsync(contract)
                if res:
                    contract = res[0]
            except Exception as exc:
                logger.warning("IBKR qualifyContractsAsync failed for %s: %s", symbol, exc)
        self._qualified_contracts[symbol] = contract
        return contract

    def _build_ib_order(self, req: OrderRequest) -> Any:
        action = "BUY" if req.side == OrderSide.BUY else "SELL"
        qty = int(req.quantity)
        try:
            mod = import_ibkr_module()
            if req.order_type == OrderType.MARKET:
                return mod.MarketOrder(action, qty, tif="IOC")
            if req.order_type == OrderType.STOP:
                stop_px = round_cme_tick(float(req.stop_price or req.price or 0.0), side=req.side.value)
                return mod.StopOrder(action, qty, stop_px, tif="DAY", outsideRth=True)
            if req.order_type == OrderType.STOP_LIMIT:
                stop_px = round_cme_tick(float(req.stop_price or req.price or 0.0), side=req.side.value)
                lim_px = round_cme_tick(float(req.price or stop_px), side=req.side.value)
                return mod.StopLimitOrder(action, qty, lim_px, stop_px, tif="DAY", outsideRth=True)
            lim_px = round_cme_tick(float(req.price or 0.0), side=req.side.value)
            return mod.LimitOrder(action, qty, lim_px, tif="DAY", outsideRth=True)
        except ImportError:
            if self._ib_factory is not None:
                return SimpleNamespace(
                    action=action,
                    totalQuantity=qty,
                    orderType=req.order_type.value,
                    lmtPrice=round_cme_tick(float(req.price or 0.0), side=req.side.value) if req.price else 0.0,
                    auxPrice=round_cme_tick(float(req.stop_price or req.price or 0.0), side=req.side.value) if req.order_type in (OrderType.STOP, OrderType.STOP_LIMIT) else 0.0,
                    tif="IOC" if req.order_type == OrderType.MARKET else "DAY",
                    outsideRth=(req.order_type != OrderType.MARKET),
                )
            raise

    def _is_futures_contract(self, contract: Any) -> bool:
        sym = str(getattr(contract, "symbol", "") or "").strip().upper()
        local_sym = str(getattr(contract, "localSymbol", "") or "").strip().upper()
        return sym in ("NQ", "MNQ") or local_sym.startswith(("NQ", "MNQ"))

    def query_remote_positions(self) -> RemotePositionSummary:
        if self._ib is None:
            return RemotePositionSummary(query_ok=False)
        try:
            rows = list(self._ib.positions())
        except Exception as exc:
            logger.error("IBKR positions() query failed: %s", exc)
            return RemotePositionSummary(query_ok=False)
        long_qty: Dict[str, int] = {}
        short_qty: Dict[str, int] = {}
        for row in rows:
            contract = getattr(row, "contract", None)
            if contract is None or not self._is_futures_contract(contract):
                continue
            pos_val = int(round(float(getattr(row, "position", 0) or 0)))
            if pos_val == 0:
                continue
            sym = _contract_to_symbol(contract)
            if pos_val > 0:
                long_qty[sym] = long_qty.get(sym, 0) + pos_val
            else:
                short_qty[sym] = short_qty.get(sym, 0) + abs(pos_val)
        return RemotePositionSummary(query_ok=True, long_qty=long_qty, short_qty=short_qty)

    def reconcile_positions(self, position_store: Optional[IPositionStore] = None) -> Dict[str, Position]:
        if self._ib is None:
            self._last_reconcile_ok = False
            if position_store is not None and not self._positions:
                loaded = position_store.load()
                with self._lock:
                    self._positions = {p.symbol: p for p in loaded.values() if p.quantity > 0}
            return self.get_positions()

        try:
            rows = list(self._ib.positions())
        except Exception as exc:
            self._last_reconcile_ok = False
            logger.critical("IBKR positions() failed during reconciliation; preserving cached ledger: %s", exc)
            if position_store is not None and not self._positions:
                loaded = position_store.load()
                with self._lock:
                    self._positions = {p.symbol: p for p in loaded.values() if p.quantity > 0}
            return self.get_positions()

        self._last_reconcile_ok = True
        remote: Dict[str, Position] = {}
        remote_dir_map: Dict[str, int] = {}
        for row in rows:
            contract = getattr(row, "contract", None)
            if contract is None or not self._is_futures_contract(contract):
                continue
            signed_qty = int(round(float(getattr(row, "position", 0) or 0)))
            if signed_qty == 0:
                continue
            sym = _contract_to_symbol(contract)
            pv, _ = self.contract_spec(sym)
            explicit_px = getattr(row, "avgPrice", None)
            if explicit_px is not None and float(explicit_px) > 0.0:
                avg_px = float(explicit_px)
            else:
                avg_cost = float(getattr(row, "avgCost", 0.0) or 0.0)
                avg_px = (avg_cost / pv) if (pv > 0 and avg_cost > 0.0) else float(self._latest_prices.get(sym, 0.0))
            cur_px = float(self._latest_prices.get(sym, avg_px) or avg_px)
            direction = 1 if signed_qty > 0 else -1
            abs_q = abs(signed_qty)
            remote_dir_map[sym] = direction
            remote[sym] = Position(
                symbol=sym, quantity=abs_q, avg_price=avg_px, current_price=cur_px,
                high_water_mark=cur_px, low_water_mark=cur_px,
                asset_class="US_FUTURE", venue="CME", contract_multiplier=pv, direction=direction,
            )

        if position_store is not None:
            remote = position_store.reconcile_with_broker_positions(remote)
            for sym, bpos in remote.items():
                if sym in remote_dir_map:
                    # Authoritative IBKR signed holding direction MUST override stale cache direction.
                    bpos.direction = remote_dir_map[sym]
        with self._lock:
            self._positions = remote
            return dict(self._positions)

    def _find_open_trades(self) -> Tuple[bool, List[Any]]:
        if self._ib is None:
            return False, []
        try:
            return True, list(self._ib.openTrades())
        except Exception as exc:
            logger.warning("IBKR openTrades() query failed: %s", exc)
            return False, []

    def is_order_still_open(self, order_id: str) -> Tuple[bool, bool]:
        ok, trades = self._find_open_trades()
        if not ok:
            return False, True
        open_ids = {str(getattr(getattr(t, "order", None), "orderId", "")) for t in trades}
        return True, (order_id in open_ids)

    def lookup_order_fill(self, order_id: str) -> Optional[Tuple[float, int]]:
        if not order_id:
            return None
        total_qty = 0
        weighted_px = 0.0
        trade = self._trades_by_id.get(order_id)
        fills: List[Any] = list(getattr(trade, "fills", []) or []) if trade is not None else []
        if not fills and self._ib is not None and hasattr(self._ib, "fills"):
            try:
                for f in self._ib.fills():
                    ex = getattr(f, "execution", None)
                    if ex is not None and str(getattr(ex, "orderId", "")) == order_id:
                        fills.append(f)
            except Exception as exc:
                logger.warning("IBKR fills() lookup failed for oid=%s: %s", order_id, exc)
        for f in fills:
            ex = getattr(f, "execution", None)
            if ex is None:
                continue
            q = int(round(float(getattr(ex, "shares", 0) or getattr(ex, "cumQty", 0) or 0)))
            px = float(getattr(ex, "price", 0.0) or getattr(ex, "avgPrice", 0.0) or 0.0)
            if q > 0 and px > 0.0:
                total_qty += q
                weighted_px += px * q
        if total_qty > 0:
            return (weighted_px / total_qty), total_qty
        return None

    def record_external_fill(
        self, order_id: str, req: OrderRequest, fill_px: float, dt: datetime, fill_qty: Optional[int] = None
    ) -> OrderEvent:
        with self._lock:
            ev, self._cash, self._realized_pnl, self._trade_seq = apply_futures_fill(
                self._positions,
                self._completed_trades,
                self._cash,
                self._realized_pnl,
                self._trade_seq,
                order_id,
                req,
                fill_px,
                dt,
                fill_qty=fill_qty,
            )
        emit_order_event(self._callbacks, ev, logger)
        return ev

    async def settle_delay(self, seconds: float) -> None:
        if seconds > 0:
            await self.clock.sleep(seconds)

    async def submit_order(self, req: OrderRequest) -> OrderEvent:
        fallback_oid = req.client_order_id or f"ibkr_{self._order_seq}"
        self._order_seq += 1
        dt = req.created_at or self.clock.now()
        if self._killed and not req.reduce_only:
            ev = make_reject_event(req, dt, "REJECTED_KILL_SWITCH_ACTIVE", order_id=fallback_oid)
            emit_order_event(self._callbacks, ev, logger)
            return ev
        if self._ib is None or (hasattr(self._ib, "isConnected") and not self._ib.isConnected()):
            ev = make_reject_event(req, dt, "IBKR_NOT_CONNECTED", order_id=fallback_oid)
            emit_order_event(self._callbacks, ev, logger)
            return ev

        contract = await self._qualify_contract(req.symbol)
        ib_order = self._build_ib_order(req)
        try:
            trade = self._ib.placeOrder(contract, ib_order)
        except Exception as exc:
            ev = make_reject_event(req, dt, f"IBKR_PLACE_ERROR:{exc}", order_id=fallback_oid)
            emit_order_event(self._callbacks, ev, logger)
            return ev

        oid = str(getattr(getattr(trade, "order", None), "orderId", "") or fallback_oid).strip()
        with self._lock:
            self._trades_by_id[oid] = trade

        if req.order_type == OrderType.MARKET:
            max_polls = max(1, int(round(self.fill_timeout_sec / max(self.fill_poll_sec, 0.01))))
            for i in range(max_polls):
                st_obj = getattr(trade, "orderStatus", None)
                status_str = str(getattr(st_obj, "status", "") or "")
                filled_q = int(round(float(getattr(st_obj, "filled", 0) or 0)))
                avg_px = float(getattr(st_obj, "avgFillPrice", 0.0) or 0.0)
                if status_str == "Filled" or (filled_q > 0 and avg_px > 0.0 and status_str in ("Cancelled", "ApiCancelled", "Inactive")):
                    if filled_q > 0 and avg_px > 0.0:
                        snapped_px = round_cme_tick(avg_px, side=req.side.value)
                        return self.record_external_fill(oid, req, snapped_px, dt, fill_qty=filled_q)
                    break
                if status_str in ("Cancelled", "ApiCancelled", "Inactive") and filled_q <= 0:
                    ev = make_reject_event(req, dt, f"IBKR_UNFILLED:{oid}", order_id=oid)
                    emit_order_event(self._callbacks, ev, logger)
                    return ev
                if i + 1 < max_polls and self.fill_poll_sec > 0:
                    await self.clock.sleep(self.fill_poll_sec)

            # Last check on fills collection before returning FILL_UNVERIFIED
            hit = self.lookup_order_fill(oid)
            if hit is not None and hit[1] > 0 and hit[0] > 0.0:
                snapped_px = round_cme_tick(hit[0], side=req.side.value)
                return self.record_external_fill(oid, req, snapped_px, dt, fill_qty=hit[1])

            logger.critical("[%s] MARKET order oid=%s did not confirm fill within timeout; fail-closed FILL_UNVERIFIED!", self.broker_name, oid)
            ev = make_reject_event(req, dt, f"FILL_UNVERIFIED:{oid}", order_id=oid)
            emit_order_event(self._callbacks, ev, logger)
            return ev

        ev = OrderEvent(
            order_id=oid, symbol=req.symbol, side=req.side, status=OrderStatus.PENDING,
            unfilled_quantity=req.quantity,
            requested_price=float(req.stop_price or req.price or 0.0),
            requested_quantity=req.quantity, dt=dt, submitted_at=dt,
            tag=req.tag, strategy_id=req.strategy_id,
        )
        with self._lock:
            self._pending_orders[oid] = ev
        emit_order_event(self._callbacks, ev, logger)
        return ev

    async def cancel_order(self, order_id: str, symbol: str = "", qty: int = 1) -> bool:
        if self._ib is None:
            return False
        target_order = None
        trade = self._trades_by_id.get(order_id)
        if trade is not None:
            target_order = getattr(trade, "order", None)
        if target_order is None:
            ok, trades = self._find_open_trades()
            if ok:
                for t in trades:
                    o = getattr(t, "order", None)
                    if o is not None and str(getattr(o, "orderId", "")) == order_id:
                        target_order = o
                        break
        if target_order is None:
            return False
        try:
            cancel_res = self._ib.cancelOrder(target_order)
        except Exception as exc:
            logger.error("IBKR cancelOrder failed for oid=%s: %s", order_id, exc)
            return False
        if cancel_res is False:
            return False
        max_polls = max(1, int(round(self.fill_timeout_sec / max(self.fill_poll_sec, 0.01))))
        for i in range(max_polls):
            ok_chk, still_open = self.is_order_still_open(order_id)
            if ok_chk and not still_open:
                with self._lock:
                    self._pending_orders.pop(order_id, None)
                return True
            if i + 1 < max_polls and self.fill_poll_sec > 0:
                await self.clock.sleep(self.fill_poll_sec)
        return False

    async def cancel_pending(self, symbol: Optional[str] = None) -> List[str]:
        cancelled: List[str] = []
        for oid, ev in list(self._pending_orders.items()):
            if symbol is not None and ev.symbol != symbol:
                continue
            if await self.cancel_order(oid, symbol=ev.symbol, qty=ev.unfilled_quantity or ev.requested_quantity):
                cancelled.append(oid)
        return cancelled

    async def sync_open_orders(self) -> List[OrderEvent]:
        ok, trades = self._find_open_trades()
        self._last_sync_orders_ok = ok
        if not ok:
            return self.get_pending_orders()
        events: List[OrderEvent] = []
        with self._lock:
            self._pending_orders.clear()
            for t in trades:
                contract = getattr(t, "contract", None)
                order = getattr(t, "order", None)
                st = getattr(t, "orderStatus", None)
                if contract is None or order is None or not self._is_futures_contract(contract):
                    continue
                oid = str(getattr(order, "orderId", "") or "").strip()
                if not oid:
                    continue
                sym = _contract_to_symbol(contract)
                action = str(getattr(order, "action", "BUY") or "BUY").upper()
                side = OrderSide.BUY if action == "BUY" else OrderSide.SELL
                tot_q = int(round(float(getattr(order, "totalQuantity", 0) or 0)))
                rem_q = int(round(float(getattr(st, "remaining", tot_q) if st is not None else tot_q)))
                ev = OrderEvent(
                    order_id=oid, symbol=sym, side=side, status=OrderStatus.PENDING,
                    unfilled_quantity=max(0, rem_q), requested_quantity=max(0, tot_q), dt=self.clock.now(),
                )
                self._pending_orders[oid] = ev
                self._trades_by_id[oid] = t
                events.append(ev)
        return events

    async def emergency_kill_switch(self, reason: str = "EMERGENCY_KILL_SWITCH") -> Dict[str, Any]:
        logger.critical("🚨 [%s] EMERGENCY KILL SWITCH ACTIVATED: %s", self.broker_name, reason)
        self._killed = True
        cancelled_ids: List[str] = []
        flattened: List[str] = []
        uncancelled_map: Dict[str, str] = {}
        orders_query_failed = False

        for oid, ev in list(self._pending_orders.items()):
            q = ev.unfilled_quantity or ev.requested_quantity
            if await self.cancel_order(oid, symbol=ev.symbol, qty=q):
                cancelled_ids.append(oid)
            else:
                uncancelled_map[oid] = ev.symbol

        orders_ok, open_trades = self._find_open_trades()
        if not orders_ok:
            orders_query_failed = True
            logger.critical("[%s] Kill switch openTrades() failed — aborting MARKET flattens!", self.broker_name)
        else:
            still_open_ids = {str(getattr(getattr(t, "order", None), "orderId", "")) for t in open_trades}
            for oid in list(uncancelled_map.keys()):
                if oid not in still_open_ids:
                    uncancelled_map.pop(oid, None)
            for t in open_trades:
                contract = getattr(t, "contract", None)
                order = getattr(t, "order", None)
                if contract is None or order is None or not self._is_futures_contract(contract):
                    continue
                oid = str(getattr(order, "orderId", "") or "").strip()
                sym = _contract_to_symbol(contract)
                if not oid or oid in cancelled_ids:
                    continue
                if await self.cancel_order(oid, symbol=sym):
                    cancelled_ids.append(oid)
                    uncancelled_map.pop(oid, None)
                else:
                    uncancelled_map[oid] = sym

        uncancelled_orders = list(uncancelled_map.keys())
        uncancelled_symbols = {s for s in uncancelled_map.values() if s}

        if not orders_query_failed:
            skip_step4_symbols: set[str] = set()
            for sym, pos in list(self._positions.items()):
                orig_qty = int(pos.quantity)
                if orig_qty <= 0 or sym in uncancelled_symbols:
                    continue
                close_side = OrderSide.SELL if pos.direction > 0 else OrderSide.BUY
                req = OrderRequest(
                    symbol=sym, side=close_side, order_type=OrderType.MARKET,
                    quantity=orig_qty, price=pos.current_price or pos.avg_price,
                    tag=reason, created_at=self.clock.now(),
                    strategy_id=pos.strategy_id, asset_class="US_FUTURE",
                    is_entry=False, reduce_only=True,
                )
                ev = await self.submit_order(req)
                if ev.status == OrderStatus.FILLED and ev.filled_quantity > 0:
                    flattened.append(f"{sym}:{close_side.value}:{ev.filled_quantity}")
                    if ev.filled_quantity >= orig_qty:
                        skip_step4_symbols.add(sym)
                elif "FILL_UNVERIFIED" in str(ev.message or ""):
                    skip_step4_symbols.add(sym)

            rem_summary = self.query_remote_positions()
            if rem_summary.query_ok:
                for is_long, qty_map in ((True, rem_summary.long_qty), (False, rem_summary.short_qty)):
                    for sym, qty in qty_map.items():
                        if qty <= 0 or sym in skip_step4_symbols or sym in uncancelled_symbols:
                            continue
                        close_side = OrderSide.SELL if is_long else OrderSide.BUY
                        req = OrderRequest(
                            symbol=sym, side=close_side, order_type=OrderType.MARKET,
                            quantity=qty, price=self._latest_prices.get(sym, 0.0),
                            tag=reason, created_at=self.clock.now(),
                            asset_class="US_FUTURE", is_entry=False, reduce_only=True,
                        )
                        ev_rem = await self.submit_order(req)
                        if ev_rem.status == OrderStatus.FILLED and ev_rem.filled_quantity > 0:
                            flattened.append(f"REMOTE:{sym}:{close_side.value}:{ev_rem.filled_quantity}")

        return {
            "reason": reason,
            "cancelled_orders": cancelled_ids,
            "flattened_positions": flattened,
            "uncancelled_orders": uncancelled_orders,
            "orders_query_failed": orders_query_failed,
        }

    def check_connectivity(self) -> Tuple[bool, str]:
        try:
            with socket.create_connection((self.host, self.port), timeout=2.0):
                pass
            return True, f"{self.broker_name} TWS {self.host}:{self.port} reachable"
        except Exception as exc:
            return False, f"{self.broker_name} TWS {self.host}:{self.port} unreachable ({exc})"
