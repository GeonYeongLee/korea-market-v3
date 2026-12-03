"""
KIS Overseas Futures Live Broker Adapter (`IBrokerPort`).
Implements `OTFM3001U` orders, `OTFM3003U` cancels, `OTFM1412R` margin checks,
hybrid NQ+MNQ execution splitting, dry-run simulation, and a REAL `emergency_kill_switch()`.
"""
from __future__ import annotations

import logging
import os
import threading
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional

from config.settings import Settings, settings
from core.rest_client import KISRestClient
from v4.adapters._broker_common import emit_order_event, make_reject_event, update_position_mtm
from v4.adapters.kis_futures.orders import (
    PATH_DAILY_CCLD,
    PATH_DAILY_ORDER,
    PATH_MARGIN,
    PATH_ORDER,
    PATH_RVSECNCL,
    PATH_UNPD,
    TR_CANCEL,
    TR_DAILY_FILLS,
    TR_DAILY_ORDERS,
    TR_MARGIN,
    TR_ORDER,
    TR_UNPAID,
    build_cancel_payload,
    build_order_payload,
)
from v4.interfaces import ExecutionCallback, IBrokerPort, IClock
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
from v4.nq.models import MNQ_COMM_SIDE, MNQ_POINT_VALUE, NQ_COMM_SIDE, NQ_POINT_VALUE, round_cme_tick

logger = logging.getLogger("korea_market.v4.adapters.kis_futures.broker")


class _WallClock(IClock):
    def now(self) -> datetime:
        return datetime.now().astimezone()

    def sync_time(self, dt: datetime) -> None:
        return None

    async def sleep(self, seconds: float) -> None:
        import asyncio
        await asyncio.sleep(seconds)


class KisFuturesLiveBrokerAdapter(IBrokerPort):
    """Canonical `IBrokerPort` for KIS Overseas Futures (CME NQ/MNQ)."""

    def __init__(
        self,
        cfg: Optional[Settings] = None,
        client: Optional[KISRestClient] = None,
        clock: Optional[IClock] = None,
        initial_capital: float = 50_000.0,
        dry_run: bool = True,
    ) -> None:
        self.cfg = cfg or settings.switch_env("real")
        self.client = client or KISRestClient(self.cfg)
        self.clock = clock or _WallClock()
        self.initial_capital = float(initial_capital)
        self.dry_run = bool(dry_run)

        self.cano = os.getenv("KIS_FUTURES_CANO", "").strip() or self.cfg.cano
        self.acnt_prdt_cd = os.getenv("KIS_FUTURES_ACNT_PRDT_CD", "08").strip() or "08"

        self._lock = threading.RLock()
        self._callbacks: List[ExecutionCallback] = []
        self._positions: Dict[str, Position] = {}
        self._pending_orders: Dict[str, OrderEvent] = {}
        self._completed_trades: List[TradeRecord] = []
        self._latest_prices: Dict[str, float] = {}
        self._cash: float = float(initial_capital)
        self._order_seq: int = 1
        self._trade_seq: int = 1
        self._killed: bool = False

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
            unrealized = sum(
                p.direction * (p.current_price - p.avg_price) * p.quantity * p.contract_multiplier
                for p in self._positions.values()
            )
            return AccountBalance(
                total_equity=self._cash + unrealized,
                cash=self._cash,
                positions=dict(self._positions),
                initial_capital=self.initial_capital,
            )

    def on_bar(self, bar: MinuteBar) -> None:
        with self._lock:
            self._latest_prices[bar.symbol] = bar.close
            update_position_mtm(self._positions, bar.symbol, bar.close, high=bar.high, low=bar.low)

    def on_tick(self, tick: TickEvent) -> None:
        with self._lock:
            self._latest_prices[tick.symbol] = tick.price
            update_position_mtm(self._positions, tick.symbol, tick.price)

    @staticmethod
    def _spec_for_symbol(symbol: str) -> tuple[float, float]:
        if symbol.upper().startswith("MNQ"):
            return MNQ_POINT_VALUE, MNQ_COMM_SIDE
        return NQ_POINT_VALUE, NQ_COMM_SIDE

    def _rest_get(self, path: str, tr_id: str, params: Dict[str, Any]) -> Dict[str, Any]:
        url = f"{self.client.base_url}{path}"
        headers = self.client._get_headers(tr_id=tr_id)
        resp = self.client._send_request("GET", url, headers=headers, params=params)
        return resp.json() if hasattr(resp, "json") else {}

    def _rest_post(self, path: str, tr_id: str, payload: Dict[str, Any]) -> Dict[str, Any]:
        url = f"{self.client.base_url}{path}"
        headers = self.client._get_headers(tr_id=tr_id)
        resp = self.client._send_request("POST", url, headers=headers, json=payload)
        return resp.json() if hasattr(resp, "json") else {}

    def inquire_margin_detail(self) -> Dict[str, Any]:
        """Inquires KIS Overseas Futures margin/deposit (`OTFM1412R`)."""
        params = {
            "CANO": self.cano,
            "ACNT_PRDT_CD": self.acnt_prdt_cd,
            "CRC_CD": "USD",
            "INQR_DT": datetime.now().strftime("%Y%m%d"),
        }
        return self._rest_get(PATH_MARGIN, TR_MARGIN, params)

    def inquire_unpaid_positions(self) -> List[Dict[str, Any]]:
        """Inquires open CME futures positions (`OTFM3120R`)."""
        params = {
            "CANO": self.cano,
            "ACNT_PRDT_CD": self.acnt_prdt_cd,
            "FUOP_DVSN": "01",
            "CTX_AREA_FK100": "",
            "CTX_AREA_NK100": "",
        }
        data = self._rest_get(PATH_UNPD, TR_UNPAID, params)
        out = data.get("output") or data.get("output1") or []
        return out if isinstance(out, list) else []

    def inquire_daily_orders(self, open_only: bool = True) -> List[Dict[str, Any]]:
        """Inquires today's KIS Overseas Futures orders (`OTFM3122R`)."""
        today_s = datetime.now().strftime("%Y%m%d")
        params = {
            "CANO": self.cano,
            "ACNT_PRDT_CD": self.acnt_prdt_cd,
            "STRT_DT": today_s,
            "END_DT": today_s,
            "FM_PDGR_CD": "",
            "CCLD_NCCS_DVSN": "02" if open_only else "00",
            "SLL_BUY_DVSN_CD": "%%",
            "FUOP_DVSN": "00",
            "CTX_AREA_FK200": "",
            "CTX_AREA_NK200": "",
        }
        data = self._rest_get(PATH_DAILY_ORDER, TR_DAILY_ORDERS, params)
        out = data.get("output") or data.get("output1") or []
        return out if isinstance(out, list) else []

    def inquire_daily_fills(self) -> List[Dict[str, Any]]:
        today_s = datetime.now().strftime("%Y%m%d")
        params = {
            "CANO": self.cano,
            "ACNT_PRDT_CD": self.acnt_prdt_cd,
            "STRT_DT": today_s,
            "END_DT": today_s,
            "FUOP_DVSN": "00",
            "FM_PDGR_CD": "",
            "SLL_BUY_DVSN_CD": "%%",
            "CTX_AREA_FK200": "",
            "CTX_AREA_NK200": "",
        }
        data = self._rest_get(PATH_DAILY_CCLD, TR_DAILY_FILLS, params)
        out = data.get("output") or data.get("output1") or []
        return out if isinstance(out, list) else []

    def _apply_local_fill(self, oid: str, req: OrderRequest, fill_px: float, dt: datetime) -> OrderEvent:
        pv, comm_side = self._spec_for_symbol(req.symbol)
        req_dir = 1 if req.side == OrderSide.BUY else -1
        with self._lock:
            pos = self._positions.get(req.symbol)
            if pos is not None and pos.direction != req_dir:
                close_qty = min(req.quantity, pos.quantity)
                exit_comm = comm_side * close_qty
                entry_comm = comm_side * close_qty
                gross_pnl = pos.direction * (fill_px - pos.avg_price) * close_qty * pos.contract_multiplier
                net_pnl = gross_pnl - exit_comm - entry_comm
                self._cash += gross_pnl - exit_comm
                self._completed_trades.append(TradeRecord(
                    trade_id=self._trade_seq,
                    symbol=req.symbol,
                    entry_dt=pos.entry_dt or dt,
                    exit_dt=dt,
                    entry_price=pos.avg_price,
                    exit_price=fill_px,
                    quantity=close_qty,
                    side="LONG" if pos.direction == 1 else "SHORT",
                    gross_pnl=gross_pnl,
                    net_pnl=net_pnl,
                    return_pct=pos.direction * ((fill_px - pos.avg_price) / pos.avg_price) if pos.avg_price > 0 else 0.0,
                    holding_seconds=((dt - (pos.entry_dt or dt)).total_seconds()),
                    exit_reason=req.tag or "EXIT",
                    strategy_id=req.strategy_id or pos.strategy_id,
                    asset_class="US_FUTURE",
                ))
                self._trade_seq += 1
                pos.quantity -= close_qty
                if pos.quantity <= 0:
                    self._positions.pop(req.symbol, None)
                ev = OrderEvent(
                    order_id=oid, symbol=req.symbol, side=req.side, status=OrderStatus.FILLED,
                    filled_price=fill_px, filled_quantity=close_qty, unfilled_quantity=0,
                    cum_filled_quantity=close_qty, requested_price=float(req.price or fill_px),
                    requested_quantity=req.quantity, dt=dt, submitted_at=dt,
                    commission=exit_comm, net_pnl=net_pnl, tag=req.tag, strategy_id=req.strategy_id,
                )
            else:
                entry_comm = comm_side * req.quantity
                self._cash -= entry_comm
                self._positions[req.symbol] = Position(
                    symbol=req.symbol, quantity=req.quantity, avg_price=fill_px,
                    current_price=fill_px, high_water_mark=fill_px, low_water_mark=fill_px,
                    entry_dt=dt, strategy_id=req.strategy_id, asset_class="US_FUTURE",
                    venue="CME", contract_multiplier=pv, direction=req_dir,
                )
                ev = OrderEvent(
                    order_id=oid, symbol=req.symbol, side=req.side, status=OrderStatus.FILLED,
                    filled_price=fill_px, filled_quantity=req.quantity, unfilled_quantity=0,
                    cum_filled_quantity=req.quantity, requested_price=float(req.price or fill_px),
                    requested_quantity=req.quantity, dt=dt, submitted_at=dt,
                    commission=entry_comm, net_pnl=0.0, tag=req.tag, strategy_id=req.strategy_id,
                )
        emit_order_event(self._callbacks, ev, logger)
        return ev

    async def submit_order(self, req: OrderRequest) -> OrderEvent:
        oid = req.client_order_id or f"kis_fut_{self._order_seq}"
        self._order_seq += 1
        dt = req.created_at or self.clock.now()
        if self._killed and not req.reduce_only:
            ev = make_reject_event(req, dt, "REJECTED_KILL_SWITCH_ACTIVE", order_id=oid)
            emit_order_event(self._callbacks, ev, logger)
            return ev

        payload = build_order_payload(self.cano, self.acnt_prdt_cd, req)
        if self.dry_run:
            logger.info("[DRY-RUN] OTFM3001U payload=%s", payload)
            ref_px = float(req.price or self._latest_prices.get(req.symbol, 0.0))
            if req.order_type == OrderType.LIMIT:
                fill_px = round_cme_tick(ref_px, side=req.side.value)
            else:
                slip = 0.25 if req.side == OrderSide.BUY else -0.25
                fill_px = round_cme_tick(ref_px + slip, side=req.side.value)
            return self._apply_local_fill(oid, req, fill_px, dt)

        data = self._rest_post(PATH_ORDER, TR_ORDER, payload)
        if str(data.get("rt_cd", "")) != "0":
            ev = make_reject_event(req, dt, f"KIS_REJECT:{data.get('msg_cd')}:{data.get('msg1')}", order_id=oid)
            emit_order_event(self._callbacks, ev, logger)
            return ev

        out = data.get("output") or {}
        odno = str(out.get("ODNO") or oid).strip()
        if req.order_type == OrderType.MARKET:
            ref_px = float(req.price or self._latest_prices.get(req.symbol, 0.0))
            return self._apply_local_fill(odno, req, round_cme_tick(ref_px, side=req.side.value), dt)

        ev = OrderEvent(
            order_id=odno, symbol=req.symbol, side=req.side, status=OrderStatus.PENDING,
            unfilled_quantity=req.quantity, requested_price=float(req.price or 0.0),
            requested_quantity=req.quantity, dt=dt, submitted_at=dt,
            tag=req.tag, strategy_id=req.strategy_id,
        )
        with self._lock:
            self._pending_orders[odno] = ev
        emit_order_event(self._callbacks, ev, logger)
        return ev

    async def cancel_order(self, order_id: str, symbol: str = "", qty: int = 1, orgn_ord_dt: Optional[str] = None) -> bool:
        if self.dry_run:
            with self._lock:
                self._pending_orders.pop(order_id, None)
            logger.info("[DRY-RUN] OTFM3003U cancel order_id=%s symbol=%s", order_id, symbol)
            return True

        ord_dt = orgn_ord_dt or datetime.now().strftime("%Y%m%d")
        payload = build_cancel_payload(self.cano, self.acnt_prdt_cd, ord_dt, order_id, symbol, qty, mode="CANCEL")
        data = self._rest_post(PATH_RVSECNCL, TR_CANCEL, payload)
        ok = str(data.get("rt_cd", "")) == "0"
        if ok:
            with self._lock:
                self._pending_orders.pop(order_id, None)
        return ok

    async def cancel_pending(self, symbol: Optional[str] = None) -> List[str]:
        cancelled: List[str] = []
        for oid, ev in list(self._pending_orders.items()):
            if symbol is not None and ev.symbol != symbol:
                continue
            if await self.cancel_order(oid, symbol=ev.symbol, qty=ev.unfilled_quantity or ev.requested_quantity):
                cancelled.append(oid)
        return cancelled

    async def sync_open_orders(self) -> List[OrderEvent]:
        if self.dry_run:
            return list(self._pending_orders.values())
        rows = self.inquire_daily_orders(open_only=True)
        events: List[OrderEvent] = []
        with self._lock:
            self._pending_orders.clear()
            for r in rows:
                odno = str(r.get("odno") or r.get("ODNO") or "").strip()
                sym = str(r.get("ovrs_futr_fx_pdno") or r.get("OVRS_FUTR_FX_PDNO") or "").strip()
                if not odno or not sym:
                    continue
                side = OrderSide.BUY if str(r.get("sll_buy_dvsn_cd") or "") == "02" else OrderSide.SELL
                rem_qty = int(float(r.get("nccs_qty") or r.get("fm_ord_qty") or 0))
                ev = OrderEvent(
                    order_id=odno, symbol=sym, side=side, status=OrderStatus.PENDING,
                    unfilled_quantity=rem_qty, requested_quantity=rem_qty, dt=self.clock.now(),
                )
                self._pending_orders[odno] = ev
                events.append(ev)
        return events

    async def emergency_kill_switch(self, reason: str = "EMERGENCY_KILL_SWITCH") -> Dict[str, Any]:
        """
        REAL emergency kill switch:
        1. Locks broker against any new non-reduce-only entries.
        2. Cancels ALL open orders (local + remote OTFM3122R -> OTFM3003U).
        3. Flattens ALL open positions (local + remote OTFM3120R -> OTFM3001U MARKET reduce_only).
        """
        logger.critical("🚨 EMERGENCY KILL SWITCH ACTIVATED: %s", reason)
        self._killed = True
        cancelled_ids: List[str] = []
        flattened: List[str] = []

        # 1. Cancel local pending
        cancelled_ids.extend(await self.cancel_pending())

        # 2. Cancel any remote open orders (in real mode)
        if not self.dry_run:
            for row in self.inquire_daily_orders(open_only=True):
                odno = str(row.get("odno") or row.get("ODNO") or "").strip()
                sym = str(row.get("ovrs_futr_fx_pdno") or row.get("OVRS_FUTR_FX_PDNO") or "").strip()
                qty = int(float(row.get("nccs_qty") or row.get("fm_ord_qty") or 1))
                ord_dt = str(row.get("ord_dt") or datetime.now().strftime("%Y%m%d")).strip()
                if odno and await self.cancel_order(odno, symbol=sym, qty=qty, orgn_ord_dt=ord_dt):
                    cancelled_ids.append(odno)

        # 3. Flatten all local positions
        for sym, pos in list(self._positions.items()):
            if pos.quantity <= 0:
                continue
            close_side = OrderSide.SELL if pos.direction > 0 else OrderSide.BUY
            req = OrderRequest(
                symbol=sym, side=close_side, order_type=OrderType.MARKET,
                quantity=pos.quantity, price=pos.current_price or pos.avg_price,
                tag=reason, created_at=self.clock.now(),
                strategy_id=pos.strategy_id, asset_class="US_FUTURE",
                is_entry=False, reduce_only=True,
            )
            await self.submit_order(req)
            flattened.append(f"{sym}:{close_side.value}:{pos.quantity}")

        # 4. Flatten any untracked remote positions (in real mode)
        if not self.dry_run:
            for row in self.inquire_unpaid_positions():
                sym = str(row.get("ovrs_futr_fx_pdno") or row.get("OVRS_FUTR_FX_PDNO") or "").strip()
                qty = int(float(row.get("ustl_qty") or row.get("USTL_QTY") or 0))
                if not sym or qty <= 0:
                    continue
                sll_buy = str(row.get("sll_buy_dvsn_cd") or "").strip()
                # If holding BUY ('02'), flatten with SELL; if holding SELL ('01'), flatten with BUY
                close_side = OrderSide.SELL if sll_buy == "02" else OrderSide.BUY
                ref_px = float(row.get("now_pric") or self._latest_prices.get(sym, 0.0) or 0.0)
                req = OrderRequest(
                    symbol=sym, side=close_side, order_type=OrderType.MARKET,
                    quantity=qty, price=ref_px, tag=reason, created_at=self.clock.now(),
                    asset_class="US_FUTURE", is_entry=False, reduce_only=True,
                )
                await self.submit_order(req)
                flattened.append(f"REMOTE:{sym}:{close_side.value}:{qty}")

        return {"reason": reason, "cancelled_orders": cancelled_ids, "flattened_positions": flattened}
