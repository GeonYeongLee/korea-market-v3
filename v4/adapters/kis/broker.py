"""
KIS REAL-Live Broker Adapter (`IBrokerPort`) for Korea Market v4.
Handles `TTTC*` REST orders, Phase-2 ccld recovery, BUY rejection lockout, WS fills, and sync.
"""

from __future__ import annotations

import asyncio
import logging
import math
import threading
from datetime import datetime
from typing import Any

from config.settings import Settings, settings
from core.rest_client import KISRestClient
from v4.adapters._broker_common import emit_order_event, make_reject_event, update_position_mtm
from v4.adapters.kis.broker_orders import (
    cancel_rest_order,
    extract_ccld_exchanges,
    extract_ccld_org_nos,
    extract_order_ack,
    inspect_ccld_order,
    is_already_cancelled_response,
    parse_ccld_pending_events,
    resolve_order_price,
    submit_rest_order,
)
from v4.adapters.kis.broker_state import (
    apply_fill_state,
    apply_ws_execution_notice,
    drain_deferred_ws_fills,
    promote_deferred_ws_fill,
    reconcile_balance_state,
    reconcile_cancel_ccld,
    reconcile_submit_ack,
)
from v4.adapters.kis.clock import KisLiveClock
from v4.adapters.kis.venue import KisVenueResolver
from v4.interfaces import ExecutionCallback, IBrokerPort, IClock
from v4.models import (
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

logger = logging.getLogger("korea_market.v4.adapters.kis.broker")
MAX_CONSECUTIVE_BUY_REJECTIONS = 3


class KisLiveBrokerAdapter(IBrokerPort):
    """Canonical `IBrokerPort` implementation for KIS REAL-only accounts."""

    def __init__(
        self,
        cfg: Settings | None = None,
        client: KISRestClient | None = None,
        clock: IClock | None = None,
        initial_capital: float = 10_000_000.0,
        commission_rate: float = 0.00014,
        tax_rate: float = 0.0018,
        venue: KisVenueResolver | None = None,
    ) -> None:
        self.cfg = cfg or settings.switch_env("real")
        self.client = client or KISRestClient(self.cfg)
        self.clock = clock or KisLiveClock()
        self.venue = venue or KisVenueResolver()
        self.initial_capital = float(initial_capital)
        self.commission_rate = float(commission_rate)
        self.tax_rate = float(tax_rate)

        self._lock = threading.RLock()
        self._callbacks: list[ExecutionCallback] = []
        self._positions: dict[str, Position] = {}
        self._pending_orders: dict[str, OrderEvent] = {}
        self._order_cum_filled: dict[str, int] = {}
        self._order_req_qty: dict[str, int] = {}
        self._order_symbols: dict[str, str] = {}
        self._order_sides: dict[str, OrderSide] = {}
        self._order_tags: dict[str, str] = {}
        self._order_strategy_ids: dict[str, str] = {}
        self._order_exchanges: dict[str, str] = {}
        self._inflight_strategy_ids: dict[tuple[str, OrderSide], str] = {}
        self._inflight_tags: dict[tuple[str, OrderSide], str] = {}
        self._order_org_no: dict[str, str] = {}
        self._order_cum_notional: dict[str, float] = {}
        self._order_cum_pnl: dict[str, float] = {}
        self._order_cum_comm: dict[str, float] = {}
        self._order_cum_tax: dict[str, float] = {}
        self._inflight_submits: dict[tuple[str, OrderSide], int] = {}
        self._deferred_ws_fills: dict[str, tuple[str, OrderSide, datetime]] = {}
        self._early_ws_emitted: dict[str, OrderStatus] = {}
        self._filled_emitted: set[str] = set()
        self._completed_trades: list[TradeRecord] = []
        self._latest_balance: AccountBalance | None = None
        self._consecutive_buy_rejections: dict[str, int] = {}
        self._order_seq, self._trade_seq = 1, 1

    def on_execution_event(self, cb: ExecutionCallback) -> None:
        self._callbacks.append(cb)

    def set_execution_mode(self, mode: ExecutionMode) -> None:
        return None

    def _emit_event(self, ev: OrderEvent) -> None:
        with self._lock:
            if not ev.strategy_id and ev.order_id:
                ev.strategy_id = self._order_strategy_ids.get(ev.order_id, "")
            if not ev.strategy_id:
                ev.strategy_id = self._inflight_strategy_ids.get((ev.symbol, ev.side), "")
            if ev.status == OrderStatus.FILLED and ev.order_id:
                self._filled_emitted.add(ev.order_id)
        emit_order_event(self._callbacks, ev, logger)

    def get_balance(self) -> AccountBalance:
        with self._lock:
            if self._latest_balance is not None:
                return self._latest_balance
            pos_val = sum(p.current_price * p.quantity for p in self._positions.values())
            return AccountBalance(
                total_equity=self.initial_capital + pos_val,
                cash=self.initial_capital,
                positions=dict(self._positions),
                initial_capital=self.initial_capital,
            )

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

    def on_bar(self, bar: MinuteBar) -> None:
        with self._lock:
            update_position_mtm(self._positions, bar.symbol, bar.close, high=bar.high, low=bar.low)

    def on_tick(self, tick: TickEvent) -> None:
        with self._lock:
            update_position_mtm(self._positions, tick.symbol, tick.price)

    def _record_fill_delta(
        self,
        order_id: str,
        symbol: str,
        delta_qty: int,
        price: float,
        side: OrderSide,
        dt: datetime,
    ) -> tuple[int, float, float, float]:
        """Applies `delta_qty` fill under `self._lock`; returns `(cum_qty, cum_comm, cum_tax, cum_pnl)`."""
        prev_trades = len(self._completed_trades)
        sid = self._order_strategy_ids.get(order_id) or self._inflight_strategy_ids.get(
            (symbol, side), ""
        )
        self._trade_seq, self._latest_balance, comm, tax, net_pnl = apply_fill_state(
            self._positions,
            self._completed_trades,
            self._trade_seq,
            self._latest_balance,
            self.initial_capital,
            self.commission_rate,
            self.tax_rate,
            symbol,
            delta_qty,
            price,
            side,
            dt,
            exit_reason=self._order_tags.get(order_id)
            or self._inflight_tags.get((symbol, side), ""),
        )
        if sid:
            if (
                side == OrderSide.BUY
                and symbol in self._positions
                and not self._positions[symbol].strategy_id
            ):
                self._positions[symbol].strategy_id = sid
            for tr in self._completed_trades[prev_trades:]:
                if not tr.strategy_id:
                    tr.strategy_id = sid
        cum_qty = self._order_cum_filled.get(order_id, 0) + delta_qty
        self._order_cum_filled[order_id] = cum_qty
        self._order_cum_notional[order_id] = (
            self._order_cum_notional.get(order_id, 0.0) + price * delta_qty
        )
        self._order_cum_comm[order_id] = self._order_cum_comm.get(order_id, 0.0) + comm
        self._order_cum_tax[order_id] = self._order_cum_tax.get(order_id, 0.0) + tax
        self._order_cum_pnl[order_id] = self._order_cum_pnl.get(order_id, 0.0) + net_pnl
        return (
            cum_qty,
            self._order_cum_comm[order_id],
            self._order_cum_tax[order_id],
            self._order_cum_pnl[order_id],
        )

    def _make_reject(
        self, oid: str, req: OrderRequest, px: float, dt: datetime, msg: str
    ) -> OrderEvent:
        ev = make_reject_event(req, dt, msg, order_id=oid, requested_price=px)
        self._emit_event(ev)
        return ev

    def _emit_cancelled(
        self,
        order_id: str,
        sym: str,
        side: OrderSide,
        dt: datetime,
        msg: str,
        cum_filled: int | None = None,
    ) -> None:
        with self._lock:
            self._pending_orders.pop(order_id, None)
            cum_f = self._order_cum_filled.get(order_id, 0) if cum_filled is None else cum_filled
            tag = self._order_tags.get(order_id, "")
        self._emit_event(
            OrderEvent(
                order_id=order_id,
                symbol=sym,
                side=side,
                status=OrderStatus.CANCELLED,
                cum_filled_quantity=cum_f,
                dt=dt,
                message=msg,
                tag=tag,
            )
        )

    async def _refresh_balance(self, now_dt: datetime) -> None:
        bal = await asyncio.to_thread(self.client.get_balance)
        if not isinstance(bal, dict) or ("holdings" not in bal and "summary" not in bal):
            return
        orderable_cash: float | None = None
        fn = getattr(self.client, "inquire_psbl_order", None)
        if callable(fn):
            try:
                psbl = await asyncio.to_thread(fn)
                if isinstance(psbl, dict):
                    if psbl.get("ord_psbl_cash") not in (None, ""):
                        bal = {
                            **bal,
                            "summary": {
                                **(bal.get("summary") or {}),
                                "ord_psbl_cash": psbl["ord_psbl_cash"],
                            },
                        }
                    # Sizing basis WITHOUT margin credit. Official KIS semantics:
                    # 미수 사용 X -> `nrcvb_buy_amt` (미수없는매수금액, the no-margin
                    # max buy amount); 미수 사용 O -> `max_buy_amt` (최대매수금액,
                    # assumes margin use). This account must not size on margin,
                    # so prefer `nrcvb_buy_amt` and use `max_buy_amt` only as a
                    # fallback when nrcvb_buy_amt is missing/blank/unparseable.
                    # Queried via the default inquire_psbl_order() context (symbol
                    # 005930, price 0), so the amount is truncated to that
                    # symbol/price context — still the best account-level proxy,
                    # and authoritative when present even if smaller than deposit
                    # cash (it is KIS's own max-buy computation). If both fields
                    # are missing/blank/unparseable, orderable_cash stays None and
                    # sizing falls back to cash.
                    for key in ("nrcvb_buy_amt", "max_buy_amt"):
                        raw = psbl.get(key)
                        if raw is None or str(raw).strip() == "":
                            continue
                        try:
                            parsed = float(raw)
                        except (TypeError, ValueError):
                            continue
                        if not math.isfinite(parsed) or parsed < 0.0:
                            continue
                        orderable_cash = parsed
                        break
            except Exception as exc:
                logger.warning("inquire_psbl_order failed: %s", exc, exc_info=True)
        with self._lock:
            self._latest_balance = reconcile_balance_state(
                self._positions, bal, self.initial_capital, now_dt, orderable_cash=orderable_cash
            )
            if orderable_cash is not None and self._latest_balance.cash > 0.0:
                cash = self._latest_balance.cash
                if abs(orderable_cash - cash) / cash > 0.01:
                    logger.info("sizing basis: orderable=%s cash=%s", orderable_cash, cash)

    async def submit_order(self, req: OrderRequest) -> OrderEvent:
        now_dt = req.created_at or self.clock.now()
        oid = req.client_order_id or f"kis_{self._order_seq}"
        self._order_seq += 1
        sid_key = req.strategy_id or ""
        if (
            req.side == OrderSide.BUY
            and self._consecutive_buy_rejections.get(sid_key, 0) >= MAX_CONSECUTIVE_BUY_REJECTIONS
        ):
            return self._make_reject(
                oid, req, float(req.price or 0.0), now_dt, "BUY_LOCKOUT_CONSECUTIVE_REJECTIONS"
            )

        rounded_price = resolve_order_price(req)
        exchange = req.exchange or (
            "KRX" if req.is_auction else self.venue.order_exchange(req.symbol)
        )
        key = (req.symbol, req.side)
        with self._lock:
            known_oids = set(self._order_symbols.keys())
            self._inflight_submits[key] = self._inflight_submits.get(key, 0) + 1
            if req.strategy_id:
                self._inflight_strategy_ids[key] = req.strategy_id
            if req.tag:
                self._inflight_tags[key] = req.tag
        try:
            resp = await submit_rest_order(
                self.client, req, rounded_price, exchange=exchange, known_order_ids=known_oids
            )
            if str(resp.get("rt_cd", "")) != "0":
                promoted = promote_deferred_ws_fill(self, req, rounded_price, now_dt)
                if promoted is not None:
                    if req.side == OrderSide.BUY:
                        self._consecutive_buy_rejections[sid_key] = 0
                    self._emit_event(promoted)
                    return promoted
                msg = str(resp.get("msg1") or "ORDER_REJECTED")
                if req.side == OrderSide.BUY:
                    self._consecutive_buy_rejections[sid_key] = (
                        self._consecutive_buy_rejections.get(sid_key, 0) + 1
                    )
                    if any(
                        t in msg.upper()
                        for t in ("초과", "부족", "예수금", "가능금액", "INSUFFICIENT", "BALANCE")
                    ):
                        try:
                            await self._refresh_balance(now_dt)
                        except Exception as exc:
                            logger.warning(
                                "Balance refresh after BUY reject failed: %s", exc, exc_info=True
                            )
                return self._make_reject(
                    oid, req, float(rounded_price or req.price or 0.0), now_dt, msg
                )
            if req.side == OrderSide.BUY:
                self._consecutive_buy_rejections[sid_key] = 0

            odno, org_no, p2_qty, p2_px = extract_order_ack(resp, oid)
            resolved_exch = str(resp.get("_resolved_exchange") or exchange or "")
            if odno and (req.strategy_id or resolved_exch):
                with self._lock:
                    if req.strategy_id:
                        self._order_strategy_ids[odno] = req.strategy_id
                    if resolved_exch:
                        self._order_exchanges[odno] = resolved_exch
            ev, should_emit = reconcile_submit_ack(
                self,
                req,
                odno,
                org_no,
                p2_qty,
                p2_px,
                float(rounded_price or req.price or 0.0),
                str(resp.get("msg1") or ""),
                now_dt,
            )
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

    async def cancel_order(self, order_id: str, symbol: str = "") -> bool:
        with self._lock:
            pend = self._pending_orders.get(order_id)
            sym = symbol or (pend.symbol if pend else self._order_symbols.get(order_id, ""))
            side = pend.side if pend else self._order_sides.get(order_id, OrderSide.BUY)
            org_no, req_qty = (
                self._order_org_no.get(order_id) or "00000",
                self._order_req_qty.get(order_id, 0),
            )
            exch = self._order_exchanges.get(order_id)
            if req_qty > 0 and self._order_cum_filled.get(order_id, 0) >= req_qty:
                self._pending_orders.pop(order_id, None)
                return False
        ok, resp, ccld_ok, info = await cancel_rest_order(
            self.client, order_id, org_no, sym, exchange=exch
        )
        now_dt = self.clock.now()
        if ok:
            self._emit_cancelled(order_id, sym, side, now_dt, "CANCELLED")
            return True
        if info is not None:
            ev_fill, cancel_info = reconcile_cancel_ccld(
                self, order_id, sym, side, req_qty, info, now_dt
            )
            if ev_fill is not None:
                self._emit_event(ev_fill)
            elif cancel_info is not None:
                self._emit_cancelled(
                    order_id, sym, side, now_dt, cancel_info[0], cum_filled=cancel_info[1]
                )
            return False
        if ccld_ok and is_already_cancelled_response(resp):
            self._emit_cancelled(
                order_id, sym, side, now_dt, str(resp.get("msg1") or "ALREADY_CANCELLED")
            )
            return False
        logger.warning(
            "Cancel inconclusive/still open for %s (%s); keeping in _pending_orders", order_id, sym
        )
        return False

    async def cancel_pending(self, symbol: str | None = None) -> list[str]:
        with self._lock:
            targets = [
                (oid, o.symbol)
                for oid, o in self._pending_orders.items()
                if symbol is None or o.symbol == symbol
            ]
        return [
            oid
            for oid, sym in targets
            if await self.cancel_order(oid, symbol=sym or self._order_symbols.get(oid, ""))
        ]

    def handle_execution_notice(self, notice: dict[str, Any]) -> None:
        """Processes WS `H0STCNI0`/`H0STCNI9` execution notice and emits canonical `OrderEvent`."""
        ev = apply_ws_execution_notice(self, notice, self.clock.now())
        if ev is not None:
            self._emit_event(ev)

    async def sync_open_orders(self) -> list[OrderEvent]:
        """Reconciles open orders, missed fills, and holdings against KIS `inquire_daily_ccld` and `get_balance`."""
        with self._lock:
            prev_pending = dict(self._pending_orders)
        records = await asyncio.to_thread(self.client.inquire_daily_ccld, None, "", "00")
        now_dt = self.clock.now()
        events = parse_ccld_pending_events(records, now_dt)
        open_ids = {ev.order_id for ev in events}
        for oid, prev in prev_pending.items():
            if oid in open_ids or (info := inspect_ccld_order(records, oid)) is None:
                continue
            ev_fill, cancel_info = reconcile_cancel_ccld(
                self,
                oid,
                prev.symbol,
                prev.side,
                self._order_req_qty.get(oid, prev.requested_quantity),
                info,
                now_dt,
            )
            if ev_fill is not None:
                self._emit_event(ev_fill)
            elif cancel_info is not None:
                self._emit_cancelled(
                    oid, prev.symbol, prev.side, now_dt, cancel_info[0], cum_filled=cancel_info[1]
                )
        await self._refresh_balance(now_dt)
        with self._lock:
            sym_sids = {
                self._order_symbols[o]: s
                for o, s in self._order_strategy_ids.items()
                if o in self._order_symbols and s
            }
            for sym, pos in self._positions.items():
                if not pos.strategy_id and sym in sym_sids:
                    pos.strategy_id = sym_sids[sym]
            self._order_org_no.update(extract_ccld_org_nos(records))
            self._order_exchanges.update(extract_ccld_exchanges(records))
            self._pending_orders = {ev.order_id: ev for ev in events}
            for ev in events:
                pos = self._positions.get(ev.symbol)
                ev.strategy_id = self._order_strategy_ids.get(ev.order_id) or (
                    pos.strategy_id if pos else ""
                )
                ev.tag = self._order_tags.get(ev.order_id, "")
                if ev.order_id in prev_pending and prev_pending[ev.order_id].submitted_at:
                    ev.submitted_at = prev_pending[ev.order_id].submitted_at
                self._order_symbols[ev.order_id], self._order_sides[ev.order_id] = (
                    ev.symbol,
                    ev.side,
                )
                self._order_req_qty.setdefault(ev.order_id, ev.requested_quantity)
                self._order_cum_filled.setdefault(
                    ev.order_id, max(0, ev.requested_quantity - ev.unfilled_quantity)
                )
        return events
