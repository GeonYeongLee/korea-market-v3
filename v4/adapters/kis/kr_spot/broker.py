"""KIS KR Spot Broker Adapter (`v4/adapters/kis/kr_spot/broker.py`)."""
from __future__ import annotations

import logging
import threading
from datetime import datetime
from typing import Any, Dict, List, Optional, Set, Tuple
from zoneinfo import ZoneInfo

from v4.adapters.common._broker_common import emit_order_event, make_reject_event, update_position_mtm
from v4.adapters.common.order_intents import JsonOrderIntentStore
from v4.adapters.common.store import JsonPositionStore
from v4.adapters.kis.kr_spot.broker_orders import (
    cancel_rest_order, extract_order_ack, init_broker_tracking, is_already_cancelled_response,
    resolve_order_price, run_sync_open_orders, submit_rest_order,
)
from v4.adapters.kis.kr_spot.broker_state import (
    apply_fill_state, apply_ws_execution_notice, drain_deferred_ws_fills,
    promote_deferred_ws_fill, reconcile_balance_state, reconcile_cancel_ccld, reconcile_submit_ack,
)
from v4.adapters.kis.kr_spot.client import KisKrSpotClient
from v4.adapters.kis.kr_spot.clock import KisLiveClock
from v4.adapters.kis.kr_spot.venue import KisVenueResolver
from v4.adapters.kis.rest_client import KisRestClient
from v4.core.accounts import AccountProfile
from v4.core.models import (
    AccountBalance, ExecutionMode, MinuteBar, OrderEvent, OrderRequest,
    OrderSide, OrderStatus, OrderType, Position, TickEvent, TradeRecord,
)
from v4.core.ports import BrokerCapabilities, ExecutionCallback, IBrokerPort, IClock, IPositionStore
from v4.core.registry import BrokerRegistry

logger = logging.getLogger("korea_market.v4.adapters.kis.kr_spot.broker")
KST = ZoneInfo("Asia/Seoul")
MAX_CONSECUTIVE_BUY_REJECTIONS = 3


class KisKrSpotBroker(IBrokerPort):
    """Canonical `IBrokerPort` for KIS KR Spot (`paper` or `live`) with durable intent & position stores."""

    def __init__(
        self,
        profile: AccountProfile,
        *,
        client: Optional[KisKrSpotClient] = None,
        clock: Optional[IClock] = None,
        initial_capital: float = 10_000_000.0,
        commission_rate: float = 0.00014,
        tax_rate: float = 0.0018,
        venue: Optional[KisVenueResolver] = None,
        position_store: Optional[IPositionStore] = None,
        intent_store: Optional[JsonOrderIntentStore] = None,
        phase2_wait_sec: float = 1.0,
    ) -> None:
        self.profile = profile
        self.venue = venue or (client.venue if client is not None else KisVenueResolver())
        self.client = client or KisKrSpotClient(KisRestClient(profile), venue=self.venue)
        self.clock = clock or KisLiveClock()
        self.initial_capital = float(initial_capital)
        self.commission_rate = float(commission_rate)
        self.tax_rate = float(tax_rate)
        self.phase2_wait_sec = float(phase2_wait_sec)
        self.position_store: IPositionStore = position_store or JsonPositionStore(profile.ledger_path, default_tz=KST)
        self.intent_store = intent_store or JsonOrderIntentStore(profile.intents_path)

        self._lock = threading.RLock()
        self._started, self._last_reconcile_ok, self._last_sync_orders_ok = False, True, True
        self._new_entries_locked: Optional[str] = None
        self._callbacks: List[ExecutionCallback] = []
        self._positions: Dict[str, Position] = self.position_store.load()
        self._latest_balance: Optional[AccountBalance] = None
        self._consecutive_buy_rejections, self._order_seq, self._trade_seq = 0, 1, 1
        init_broker_tracking(self)

    @property
    def broker_name(self) -> str: return "kis_kr_spot"
    @property
    def account_id(self) -> str: return self.profile.account_id
    @property
    def is_simulated(self) -> bool: return False
    @property
    def last_reconcile_ok(self) -> bool: return self._last_reconcile_ok
    @property
    def last_sync_orders_ok(self) -> bool: return self._last_sync_orders_ok
    @property
    def realized_pnl(self) -> float: return sum(t.net_pnl for t in self._completed_trades)

    def capabilities(self) -> BrokerCapabilities:
        return BrokerCapabilities(supports_limit_tp=True, supports_shorting=False, supports_extended_hours=True)

    async def start(self) -> None:
        if not self._started:
            self._started = True
            self._positions = self.position_store.load()

    async def stop(self) -> None:
        if self._started:
            self._started = False
            self.position_store.save(self._positions)

    async def check_connectivity(self) -> Tuple[bool, str]:
        try:
            await self.client.get_balance()
            return True, f"kis_kr_spot ({self.profile.env}) ok"
        except Exception as exc:
            return False, str(exc)

    def _lock_new_entries(self, reason: str) -> None: self._new_entries_locked = reason
    def on_execution_event(self, cb: ExecutionCallback) -> None: self._callbacks.append(cb)
    def set_execution_mode(self, mode: ExecutionMode) -> None: return None
    def get_positions(self) -> Dict[str, Position]:
        with self._lock: return dict(self._positions)
    def get_position(self, symbol: str) -> Optional[Position]:
        with self._lock: return self._positions.get(symbol)
    def get_pending_orders(self) -> List[OrderEvent]:
        with self._lock: return list(self._pending_orders.values())
    def get_completed_trades(self) -> List[TradeRecord]:
        with self._lock: return list(self._completed_trades)
    def on_bar(self, bar: MinuteBar) -> None:
        with self._lock: update_position_mtm(self._positions, bar.symbol, bar.close, high=bar.high, low=bar.low)
    def on_tick(self, tick: TickEvent) -> None:
        with self._lock: update_position_mtm(self._positions, tick.symbol, tick.price)

    def get_balance(self) -> AccountBalance:
        with self._lock:
            if self._latest_balance is not None:
                return self._latest_balance
            pos_val = sum(p.current_price * p.quantity for p in self._positions.values())
            return AccountBalance(total_equity=self.initial_capital + pos_val, cash=self.initial_capital, positions=dict(self._positions), initial_capital=self.initial_capital)

    def _restore_intent_for_order(self, order_id: str) -> None:
        intent = self.intent_store.get(order_id)
        if not intent:
            return
        if intent.get("strategy_id"):
            self._order_strategy_ids.setdefault(order_id, str(intent["strategy_id"]))
        if intent.get("tag"):
            self._order_tags.setdefault(order_id, str(intent["tag"]))
        self._order_is_entry.setdefault(order_id, bool(intent.get("is_entry", True)))
        self._order_reduce_only.setdefault(order_id, bool(intent.get("reduce_only", False)))

    def _emit_event(self, ev: OrderEvent) -> None:
        with self._lock:
            self._restore_intent_for_order(ev.order_id)
            if not ev.strategy_id and ev.order_id:
                ev.strategy_id = self._order_strategy_ids.get(ev.order_id, "") or self._inflight_strategy_ids.get((ev.symbol, ev.side), "")
            if ev.status == OrderStatus.FILLED and ev.order_id:
                self._filled_emitted.add(ev.order_id)
        emit_order_event(self._callbacks, ev, logger)

    def _record_fill_delta(self, order_id: str, symbol: str, delta_qty: int, price: float, side: OrderSide, dt: datetime) -> tuple[int, float, float, float]:
        self._restore_intent_for_order(order_id)
        sid = self._order_strategy_ids.get(order_id) or self._inflight_strategy_ids.get((symbol, side), "")
        tag = self._order_tags.get(order_id) or self._inflight_tags.get((symbol, side), "")
        self._trade_seq, self._latest_balance, comm, tax, net_pnl = apply_fill_state(
            self._positions, self._completed_trades, self._trade_seq, self._latest_balance,
            self.initial_capital, self.commission_rate, self.tax_rate,
            symbol, delta_qty, price, side, dt, exit_reason=tag, strategy_id=sid,
        )
        self.position_store.save(self._positions)
        cum_qty = self._order_cum_filled.get(order_id, 0) + delta_qty
        self._order_cum_filled[order_id] = cum_qty
        self._order_cum_notional[order_id] = self._order_cum_notional.get(order_id, 0.0) + price * delta_qty
        self._order_cum_comm[order_id] = self._order_cum_comm.get(order_id, 0.0) + comm
        self._order_cum_tax[order_id] = self._order_cum_tax.get(order_id, 0.0) + tax
        self._order_cum_pnl[order_id] = self._order_cum_pnl.get(order_id, 0.0) + net_pnl
        return cum_qty, self._order_cum_comm[order_id], self._order_cum_tax[order_id], self._order_cum_pnl[order_id]

    def _make_reject(self, oid: str, req: OrderRequest, px: float, dt: datetime, msg: str) -> OrderEvent:
        ev = make_reject_event(req, dt, msg, order_id=oid, requested_price=px)
        self._emit_event(ev)
        return ev

    def _emit_cancelled(self, order_id: str, sym: str, side: OrderSide, dt: datetime, msg: str, cum_filled: Optional[int] = None) -> None:
        with self._lock:
            self._pending_orders.pop(order_id, None)
            self._restore_intent_for_order(order_id)
            cum_f = self._order_cum_filled.get(order_id, 0) if cum_filled is None else cum_filled
            tag, sid = self._order_tags.get(order_id, ""), self._order_strategy_ids.get(order_id, "")
            is_ent, red_on = self._order_is_entry.get(order_id, side == OrderSide.BUY), self._order_reduce_only.get(order_id, side == OrderSide.SELL)
        self._emit_event(OrderEvent(order_id=order_id, symbol=sym, side=side, status=OrderStatus.CANCELLED, cum_filled_quantity=cum_f, dt=dt, message=msg, tag=tag, strategy_id=sid, is_entry=is_ent, reduce_only=red_on))

    async def submit_order(self, req: OrderRequest) -> OrderEvent:
        now_dt = req.created_at or self.clock.now()
        oid = req.client_order_id or f"kis_{self._order_seq}"
        self._order_seq += 1
        if req.is_entry and self._new_entries_locked:
            return self._make_reject(oid, req, float(req.price or 0.0), now_dt, f"REJECTED_ENTRY_LOCKED:{self._new_entries_locked}")
        if req.side == OrderSide.BUY and self._consecutive_buy_rejections >= MAX_CONSECUTIVE_BUY_REJECTIONS:
            return self._make_reject(oid, req, float(req.price or 0.0), now_dt, "BUY_LOCKOUT_CONSECUTIVE_REJECTIONS")

        rounded_price = resolve_order_price(req)
        exchange = req.exchange or ("KRX" if req.order_type == OrderType.MARKET else self.venue.order_exchange(req.symbol, env=self.profile.env))
        key = (req.symbol, req.side)
        with self._lock:
            known_oids = set(self._order_symbols.keys())
            self._inflight_submits[key] = self._inflight_submits.get(key, 0) + 1
            if req.strategy_id:
                self._inflight_strategy_ids[key] = req.strategy_id
            if req.tag:
                self._inflight_tags[key] = req.tag
        try:
            resp = await submit_rest_order(self.client, req, rounded_price, exchange=exchange, known_order_ids=known_oids, phase2_wait_sec=self.phase2_wait_sec)
            if str(resp.get("rt_cd", "")) != "0":
                if (promoted := promote_deferred_ws_fill(self, req, rounded_price, now_dt)) is not None:
                    if req.side == OrderSide.BUY:
                        self._consecutive_buy_rejections = 0
                    self._emit_event(promoted)
                    return promoted
                if req.side == OrderSide.BUY:
                    self._consecutive_buy_rejections += 1
                return self._make_reject(oid, req, float(rounded_price or req.price or 0.0), now_dt, str(resp.get("msg1") or "ORDER_REJECTED"))
            if req.side == OrderSide.BUY:
                self._consecutive_buy_rejections = 0

            odno, org_no, p2_qty, p2_px = extract_order_ack(resp, oid)
            self.intent_store.record(odno, symbol=req.symbol, side=req.side.value, is_entry=req.is_entry, reduce_only=req.reduce_only, strategy_id=req.strategy_id, tag=req.tag, asset_class=req.asset_class.value if hasattr(req.asset_class, "value") else str(req.asset_class))
            if odno and exchange:
                with self._lock:
                    self._order_exchanges[odno] = exchange
            ev, should_emit = reconcile_submit_ack(self, req, odno, org_no, p2_qty, p2_px, float(rounded_price or req.price or 0.0), str(resp.get("msg1") or ""), now_dt)
            if should_emit:
                self._emit_event(ev)
            return ev
        finally:
            with self._lock:
                rem_in = self._inflight_submits.get(key, 1) - 1
                if rem_in <= 0:
                    self._inflight_submits.pop(key, None)
                    self._inflight_strategy_ids.pop(key, None)
                    self._inflight_tags.pop(key, None)
                else:
                    self._inflight_submits[key] = rem_in
            if rem_in <= 0:
                for ev in drain_deferred_ws_fills(self, req.symbol, req.side):
                    self._emit_event(ev)

    async def cancel_order(self, order_id: str, symbol: str = "", qty: Optional[int] = None) -> bool:
        with self._lock:
            pend = self._pending_orders.get(order_id)
            sym = symbol or (pend.symbol if pend else self._order_symbols.get(order_id, ""))
            side = pend.side if pend else self._order_sides.get(order_id, OrderSide.BUY)
            org_no, req_qty = self._order_org_no.get(order_id) or "00000", self._order_req_qty.get(order_id, 0)
            exch = self._order_exchanges.get(order_id)
            if req_qty > 0 and self._order_cum_filled.get(order_id, 0) >= req_qty:
                self._pending_orders.pop(order_id, None)
                return False
        ok, resp, ccld_ok, info = await cancel_rest_order(self.client, order_id, org_no, sym, exchange=exch)
        now_dt = self.clock.now()
        if ok:
            self._emit_cancelled(order_id, sym, side, now_dt, "CANCELLED")
            return True
        if info is not None:
            ev_fill, cancel_info = reconcile_cancel_ccld(self, order_id, sym, side, req_qty, info, now_dt)
            if ev_fill is not None:
                self._emit_event(ev_fill)
            elif cancel_info is not None:
                self._emit_cancelled(order_id, sym, side, now_dt, cancel_info[0], cum_filled=cancel_info[1])
            return False
        if ccld_ok and is_already_cancelled_response(resp):
            self._emit_cancelled(order_id, sym, side, now_dt, str(resp.get("msg1") or "ALREADY_CANCELLED"))
            return False
        return False

    async def cancel_pending(self, symbol: Optional[str] = None) -> List[str]:
        with self._lock:
            targets = [(oid, o.symbol) for oid, o in self._pending_orders.items() if symbol is None or o.symbol == symbol]
        return [oid for oid, sym in targets if await self.cancel_order(oid, symbol=sym or self._order_symbols.get(oid, ""))]

    def handle_execution_notice(self, notice: Dict[str, Any]) -> None:
        ev = apply_ws_execution_notice(self, notice, self.clock.now())
        if ev is not None:
            self._emit_event(ev)

    async def sync_open_orders(self) -> List[OrderEvent]:
        return await run_sync_open_orders(self, reconcile_balance_state, reconcile_cancel_ccld)

    async def reconcile_positions(self, position_store: Optional[IPositionStore] = None) -> Dict[str, Position]:
        now_dt = self.clock.now()
        try:
            bal = await self.client.get_balance()
            self._last_reconcile_ok = True
        except Exception as exc:
            self._last_reconcile_ok = False
            logger.error("reconcile_positions get_balance failed: %s", exc)
            return self.get_positions()
        with self._lock:
            self._latest_balance = reconcile_balance_state(self._positions, bal, self.initial_capital, now_dt)
            store = position_store or self.position_store
            reconciled = store.reconcile_with_broker_positions(self._positions)
            self._positions = reconciled
            store.save(self._positions)
            return dict(self._positions)


KisLiveBrokerAdapter = KisKrSpotBroker
BrokerRegistry.register("kis_kr_spot", KisKrSpotBroker)
