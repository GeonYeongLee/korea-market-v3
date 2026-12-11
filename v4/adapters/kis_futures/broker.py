"""
KIS Overseas Futures Live Broker Adapter (`IBrokerPort`).
Implements `OTFM3001U` orders, `OTFM3003U` cancels, `OTFM1411R` deposit/margin checks,
hybrid NQ+MNQ execution splitting, dry-run simulation, and a REAL `emergency_kill_switch()`.
"""
from __future__ import annotations

import logging
import os
import threading
from datetime import date, datetime, timedelta, timezone
from typing import Any, Dict, List, Optional, Tuple
from zoneinfo import ZoneInfo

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
from v4.nq.models import (
    MNQ_COMM_SIDE,
    MNQ_POINT_VALUE,
    NQ_COMM_SIDE,
    NQ_POINT_VALUE,
    resolve_kis_cme_symbol,
    round_cme_tick,
)
from v4.nq.ports import IFuturesBrokerPort, RemotePositionSummary

logger = logging.getLogger("korea_market.v4.adapters.kis_futures.broker")
_KST = ZoneInfo("Asia/Seoul")


class _WallClock(IClock):
    def now(self) -> datetime:
        return datetime.now().astimezone()

    def sync_time(self, dt: datetime) -> None:
        return None

    async def sleep(self, seconds: float) -> None:
        import asyncio
        await asyncio.sleep(seconds)


class KisFuturesLiveBrokerAdapter(IFuturesBrokerPort):
    """Canonical `IFuturesBrokerPort` for KIS Overseas Futures (CME NQ/MNQ)."""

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
        self._order_dates: Dict[str, str] = {}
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
        return self.dry_run

    @property
    def broker_name(self) -> str:
        return "KIS_DRY_RUN" if self.dry_run else "KIS_REAL"

    @property
    def last_reconcile_ok(self) -> bool:
        return self._last_reconcile_ok

    @property
    def last_sync_orders_ok(self) -> bool:
        return self._last_sync_orders_ok

    @property
    def realized_pnl(self) -> float:
        return self._realized_pnl

    def resolve_symbol(self, root: str, as_of: Optional[date] = None) -> Tuple[str, str]:
        return resolve_kis_cme_symbol(root, as_of=as_of)

    def contract_spec(self, symbol: str) -> tuple[float, float]:
        return self._spec_for_symbol(symbol)

    def reconcile_positions(self, position_store: Optional[IPositionStore] = None) -> Dict[str, Position]:
        return self.reconcile_remote_positions(position_store)

    def query_remote_positions(self) -> RemotePositionSummary:
        long_qty: Dict[str, int] = {}
        short_qty: Dict[str, int] = {}
        if self.dry_run:
            with self._lock:
                for p in self._positions.values():
                    if p.quantity <= 0:
                        continue
                    if p.direction > 0:
                        long_qty[p.symbol] = long_qty.get(p.symbol, 0) + int(p.quantity)
                    else:
                        short_qty[p.symbol] = short_qty.get(p.symbol, 0) + int(p.quantity)
            return RemotePositionSummary(query_ok=True, long_qty=long_qty, short_qty=short_qty)

        ok, rows = self.inquire_unpaid_positions_checked()
        if not ok:
            return RemotePositionSummary(query_ok=False)
        with self._lock:
            local_snapshot = dict(self._positions)
        for r in rows:
            sym = str(r.get("ovrs_futr_fx_pdno") or r.get("OVRS_FUTR_FX_PDNO") or "").strip()
            qty = int(float(r.get("ustl_qty") or r.get("USTL_QTY") or 0))
            if not sym or qty <= 0:
                continue
            sb = str(r.get("sll_buy_dvsn_cd") or r.get("SLL_BUY_DVSN_CD") or "").strip()
            if sb == "02":
                long_qty[sym] = long_qty.get(sym, 0) + qty
            elif sb == "01":
                short_qty[sym] = short_qty.get(sym, 0) + qty
            else:
                local_pos = local_snapshot.get(sym)
                if local_pos is not None and local_pos.direction < 0:
                    short_qty[sym] = short_qty.get(sym, 0) + qty
                else:
                    long_qty[sym] = long_qty.get(sym, 0) + qty
        return RemotePositionSummary(query_ok=True, long_qty=long_qty, short_qty=short_qty)

    def is_order_still_open(self, order_id: str) -> Tuple[bool, bool]:
        if self.dry_run:
            with self._lock:
                return True, any(ev.order_id == order_id for ev in self._pending_orders.values())
        ok_ord, open_rows = self.inquire_daily_orders_checked(open_only=True)
        if not ok_ord:
            return False, True
        open_ids = {str(r.get("odno") or r.get("ODNO") or "").strip() for r in open_rows}
        return True, (order_id in open_ids)

    def lookup_order_fill(self, order_id: str) -> Optional[Tuple[float, int]]:
        return self._lookup_actual_fill(order_id)

    def record_external_fill(
        self, order_id: str, req: OrderRequest, fill_px: float, dt: datetime, fill_qty: Optional[int] = None
    ) -> OrderEvent:
        return self._apply_local_fill(order_id, req, fill_px, dt, fill_qty=fill_qty)

    async def settle_delay(self, seconds: float) -> None:
        if seconds > 0:
            await self.clock.sleep(seconds)

    def check_connectivity(self) -> Tuple[bool, str]:
        res = self.inquire_margin_detail()
        ok = str(res.get("rt_cd", "")) == "0"
        return ok, f"OTFM1411R rt_cd={res.get('rt_cd')} msg={res.get('msg1', '')}"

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

    def _update_cme_mtm(self, symbol: str, price: float, high: Optional[float] = None, low: Optional[float] = None) -> None:
        self._latest_prices[symbol] = price
        update_position_mtm(self._positions, symbol, price, high=high, low=low)
        if symbol.upper() in ("NQ", "MNQ"):
            for pos_sym in list(self._positions.keys()):
                if pos_sym != symbol and pos_sym.upper().startswith(("NQ", "MNQ")):
                    self._latest_prices[pos_sym] = price
                    update_position_mtm(self._positions, pos_sym, price, high=high, low=low)

    def on_bar(self, bar: MinuteBar) -> None:
        with self._lock:
            self._update_cme_mtm(bar.symbol, bar.close, high=bar.high, low=bar.low)

    def on_tick(self, tick: TickEvent) -> None:
        with self._lock:
            self._update_cme_mtm(tick.symbol, tick.price)

    @staticmethod
    def _spec_for_symbol(symbol: str) -> tuple[float, float]:
        base = symbol.rsplit(":", 1)[-1].strip().upper()
        if base.startswith("MNQ"):
            return MNQ_POINT_VALUE, MNQ_COMM_SIDE
        return NQ_POINT_VALUE, NQ_COMM_SIDE

    def _rest_get(self, path: str, tr_id: str, params: Dict[str, Any]) -> Dict[str, Any]:
        if hasattr(self.client, "limiter"):
            self.client.limiter.acquire_sync()
        url = f"{self.client.base_url}{path}"
        try:
            headers = self.client._get_headers(tr_id=tr_id)
            resp = self.client._send_request("GET", url, headers=headers, params=params)
            data = resp.json() if hasattr(resp, "json") else {}
            return data if isinstance(data, dict) else {"rt_cd": "ERR", "msg1": "NON_DICT_RESPONSE"}
        except Exception as exc:
            logger.error("KIS Futures GET %s (%s) failed: %s", tr_id, path, exc)
            return {"rt_cd": "ERR", "msg_cd": "NET_ERR", "msg1": str(exc)}

    def _rest_post(self, path: str, tr_id: str, payload: Dict[str, Any]) -> Dict[str, Any]:
        if hasattr(self.client, "limiter"):
            self.client.limiter.acquire_sync()
        url = f"{self.client.base_url}{path}"
        try:
            headers = self.client._get_headers(tr_id=tr_id)
            if isinstance(self.client, KISRestClient):
                resp = self.client._send_request("POST", url, headers=headers, json=payload, allow_retry=False)
            else:
                resp = self.client._send_request("POST", url, headers=headers, json=payload)
            data = resp.json() if hasattr(resp, "json") else {}
            return data if isinstance(data, dict) else {"rt_cd": "ERR", "msg1": "NON_DICT_RESPONSE"}
        except Exception as exc:
            logger.error("KIS Futures POST %s (%s) failed: %s", tr_id, path, exc)
            return {"rt_cd": "ERR", "msg_cd": "NET_ERR", "msg1": str(exc)}

    def inquire_margin_detail(self) -> Dict[str, Any]:
        """Inquires KIS Overseas Futures margin/deposit (`OTFM1411R`)."""
        params = {
            "CANO": self.cano,
            "ACNT_PRDT_CD": self.acnt_prdt_cd,
            "CRC_CD": "USD",
            "INQR_DT": datetime.now(_KST).strftime("%Y%m%d"),
        }
        return self._rest_get(PATH_MARGIN, TR_MARGIN, params)

    def inquire_unpaid_positions_checked(self) -> Tuple[bool, List[Dict[str, Any]]]:
        """Returns `(query_ok, open_positions)` from `OTFM1412R` so callers distinguish empty vs error."""
        params = {
            "CANO": self.cano,
            "ACNT_PRDT_CD": self.acnt_prdt_cd,
            "FUOP_DVSN": "01",
            "CTX_AREA_FK100": "",
            "CTX_AREA_NK100": "",
        }
        data = self._rest_get(PATH_UNPD, TR_UNPAID, params)
        if str(data.get("rt_cd", "")) != "0":
            return False, []
        out = data.get("output") or data.get("output1") or []
        return True, (out if isinstance(out, list) else [])

    def inquire_unpaid_positions(self) -> List[Dict[str, Any]]:
        """Inquires open CME futures positions (`OTFM1412R`)."""
        ok, out = self.inquire_unpaid_positions_checked()
        if not ok:
            logger.warning("OTFM1412R unpaid positions inquiry failed; returning empty list")
        return out

    def inquire_daily_orders_checked(self, open_only: bool = True) -> Tuple[bool, List[Dict[str, Any]]]:
        """Inquires recent 2 KST days' KIS Overseas Futures orders (`OTFM3120R`) with error flag."""
        now_kst = datetime.now(_KST)
        start_s = (now_kst - timedelta(days=1)).strftime("%Y%m%d")
        end_s = now_kst.strftime("%Y%m%d")
        params = {
            "CANO": self.cano,
            "ACNT_PRDT_CD": self.acnt_prdt_cd,
            "STRT_DT": start_s,
            "END_DT": end_s,
            "FM_PDGR_CD": "",
            "CCLD_NCCS_DVSN": "02" if open_only else "00",
            "SLL_BUY_DVSN_CD": "%%",
            "FUOP_DVSN": "00",
            "CTX_AREA_FK200": "",
            "CTX_AREA_NK200": "",
        }
        data = self._rest_get(PATH_DAILY_ORDER, TR_DAILY_ORDERS, params)
        if str(data.get("rt_cd", "")) != "0":
            return False, []
        out = data.get("output") or data.get("output1") or []
        return True, (out if isinstance(out, list) else [])

    def inquire_daily_orders(self, open_only: bool = True) -> List[Dict[str, Any]]:
        """Inquires recent 2 KST days' KIS Overseas Futures orders (`OTFM3120R`) to bridge midnight rollovers."""
        ok, out = self.inquire_daily_orders_checked(open_only=open_only)
        if not ok:
            logger.warning("OTFM3120R daily orders inquiry failed; returning empty list")
        return out

    def inquire_daily_fills_checked(self) -> Tuple[bool, List[Dict[str, Any]]]:
        now_kst = datetime.now(_KST)
        start_s = (now_kst - timedelta(days=1)).strftime("%Y%m%d")
        end_s = now_kst.strftime("%Y%m%d")
        params = {
            "CANO": self.cano,
            "ACNT_PRDT_CD": self.acnt_prdt_cd,
            "STRT_DT": start_s,
            "END_DT": end_s,
            "FUOP_DVSN": "00",
            "FM_PDGR_CD": "",
            "SLL_BUY_DVSN_CD": "%%",
            "CTX_AREA_FK200": "",
            "CTX_AREA_NK200": "",
        }
        data = self._rest_get(PATH_DAILY_CCLD, TR_DAILY_FILLS, params)
        if str(data.get("rt_cd", "")) != "0":
            return False, []
        out = data.get("output") or data.get("output1") or []
        return True, (out if isinstance(out, list) else [])

    def inquire_daily_fills(self) -> List[Dict[str, Any]]:
        ok, out = self.inquire_daily_fills_checked()
        if not ok:
            logger.warning("OTFM3122R daily fills inquiry failed; returning empty list")
        return out

    def _lookup_actual_fill(self, odno: str) -> Optional[Tuple[float, int]]:
        if not odno:
            return None
        try:
            rows = self.inquire_daily_fills()
        except Exception as exc:
            logger.warning("OTFM3122R fill lookup failed for ODNO=%s: %s", odno, exc)
            return None
        total_qty = 0
        weighted_px = 0.0
        for r in rows:
            r_odno = str(r.get("odno") or r.get("ODNO") or r.get("ord_no") or "").strip()
            if r_odno == odno:
                px_raw = (
                    r.get("fm_ccld_pric")
                    or r.get("ccld_pric")
                    or r.get("avg_pric")
                    or r.get("FM_CCLD_PRIC")
                    or r.get("CCLD_PRIC")
                    or r.get("AVG_PRIC")
                    or 0
                )
                qty_raw = (
                    r.get("fm_ccld_qty")
                    or r.get("ccld_qty")
                    or r.get("tot_ccld_qty")
                    or r.get("FM_CCLD_QTY")
                    or r.get("CCLD_QTY")
                    or 0
                )
                px = float(px_raw or 0.0)
                qty = int(float(qty_raw or 0))
                if px > 0.0 and qty > 0:
                    total_qty += qty
                    weighted_px += px * qty
        if total_qty > 0:
            return (weighted_px / total_qty), total_qty
        return None

    async def _lookup_actual_fill_async(self, odno: str, attempts: int = 6, delay_sec: float = 0.25) -> Optional[Tuple[float, int]]:
        """Polls OTFM3122R briefly for settled fill price/qty; returns `(0.0, 0)` if IOC was cancelled unfilled."""
        for i in range(max(1, attempts)):
            hit = self._lookup_actual_fill(odno)
            if hit is not None:
                return hit
            if i + 1 < attempts and delay_sec > 0:
                await self.clock.sleep(delay_sec)
        try:
            ok_ord, ord_rows = self.inquire_daily_orders_checked(open_only=False)
            if ok_ord:
                for r in ord_rows:
                    r_odno = str(r.get("odno") or r.get("ODNO") or "").strip()
                    if r_odno == odno:
                        ccld_q = int(float(r.get("tot_ccld_qty") or r.get("fm_ccld_qty") or r.get("CCLD_QTY") or 0))
                        rem_q = int(float(r.get("nccs_qty") or r.get("NCCS_QTY") or 0))
                        if ccld_q == 0 and rem_q == 0:
                            return 0.0, 0
                        if ccld_q > 0:
                            px_raw = r.get("avg_pric") or r.get("fm_ccld_pric") or r.get("ccld_pric") or 0
                            px = float(px_raw or 0.0)
                            if px > 0.0:
                                return px, ccld_q
        except Exception as exc:
            logger.warning("OTFM3120R IOC verification failed for ODNO=%s: %s", odno, exc)
        return None

    def reconcile_remote_positions(self, position_store: Optional[IPositionStore] = None) -> Dict[str, Position]:
        """Synchronizes in-memory positions with remote KIS OTFM1412R (real) or ledger store (dry-run)."""
        if self.dry_run:
            self._last_reconcile_ok = True
            if position_store is None:
                return dict(self._positions)
            loaded = position_store.load()
            by_sym = {p.symbol: p for p in loaded.values() if p.quantity > 0}
            with self._lock:
                self._positions = by_sym
                return dict(self._positions)

        ok, rows = self.inquire_unpaid_positions_checked()
        self._last_reconcile_ok = ok
        if not ok:
            logger.critical("OTFM1412R failed during startup/position reconciliation; preserving existing ledger untouched!")
            if position_store is not None and not self._positions:
                loaded = position_store.load()
                by_sym = {p.symbol: p for p in loaded.values() if p.quantity > 0}
                with self._lock:
                    self._positions = by_sym
            return dict(self._positions)
        saved_dirs: Dict[str, int] = {}
        if position_store is not None:
            saved_dirs = {
                p.symbol: p.direction
                for p in position_store.load().values()
                if p.quantity > 0 and p.direction in (-1, 1)
            }
        remote: Dict[str, Position] = {}
        authoritative_dirs: Dict[str, int] = {}
        for row in rows:
            sym = str(row.get("ovrs_futr_fx_pdno") or row.get("OVRS_FUTR_FX_PDNO") or "").strip()
            qty = int(float(row.get("ustl_qty") or row.get("USTL_QTY") or 0))
            if not sym or qty <= 0:
                continue
            sll_buy = str(row.get("sll_buy_dvsn_cd") or row.get("SLL_BUY_DVSN_CD") or "").strip()
            if sll_buy == "02":
                direction = 1
                authoritative_dirs[sym] = 1
            elif sll_buy == "01":
                direction = -1
                authoritative_dirs[sym] = -1
            else:
                logger.warning("OTFM1412R row for %s has unknown sll_buy_dvsn_cd=%r; preserving saved direction or defaulting +1", sym, sll_buy)
                direction = saved_dirs.get(sym, 1)
            avg_px = float(
                row.get("pchs_avg_pric")
                or row.get("avg_pric")
                or row.get("now_pric")
                or self._latest_prices.get(sym, 0.0)
                or 0.0
            )
            cur_px = float(row.get("now_pric") or self._latest_prices.get(sym, avg_px) or avg_px)
            pv, _ = self._spec_for_symbol(sym)
            prev = remote.get(sym)
            if prev is None:
                remote[sym] = Position(
                    symbol=sym,
                    quantity=qty,
                    avg_price=avg_px,
                    current_price=cur_px,
                    high_water_mark=cur_px,
                    low_water_mark=cur_px,
                    asset_class="US_FUTURE",
                    venue="CME",
                    contract_multiplier=pv,
                    direction=direction,
                )
            else:
                if prev.direction != direction:
                    logger.critical("OTFM1412R returned conflicting directions for %s (%d vs %d)", sym, prev.direction, direction)
                tot_q = prev.quantity + qty
                prev.avg_price = (prev.avg_price * prev.quantity + avg_px * qty) / tot_q if tot_q > 0 else avg_px
                prev.quantity = tot_q
                if cur_px > 0.0:
                    prev.current_price = cur_px
                    prev.high_water_mark = max(prev.high_water_mark, cur_px)
                    prev.low_water_mark = cur_px if prev.low_water_mark <= 0.0 else min(prev.low_water_mark, cur_px)

        if position_store is not None:
            remote = position_store.reconcile_with_broker_positions(remote)
            for sym, bpos in remote.items():
                if sym in authoritative_dirs:
                    bpos.direction = authoritative_dirs[sym]
        with self._lock:
            self._positions = remote
            return dict(self._positions)

    def _apply_local_fill(
        self, oid: str, req: OrderRequest, fill_px: float, dt: datetime, fill_qty: Optional[int] = None
    ) -> OrderEvent:
        pv, comm_side = self._spec_for_symbol(req.symbol)
        exec_qty = int(fill_qty if fill_qty is not None and fill_qty > 0 else req.quantity)
        req_dir = 1 if req.side == OrderSide.BUY else -1
        with self._lock:
            pos = self._positions.get(req.symbol)
            if pos is not None and pos.direction != req_dir:
                close_qty = min(exec_qty, pos.quantity)
                exit_comm = comm_side * close_qty
                entry_comm = comm_side * close_qty
                gross_pnl = pos.direction * (fill_px - pos.avg_price) * close_qty * pos.contract_multiplier
                net_pnl = gross_pnl - exit_comm - entry_comm
                self._cash += gross_pnl - exit_comm
                self._realized_pnl += net_pnl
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
            elif req.reduce_only or not req.is_entry:
                # Closing an untracked remote position (e.g. kill switch Step 4) must NEVER spawn a phantom local Position.
                exit_comm = comm_side * exec_qty
                self._cash -= exit_comm
                self._realized_pnl -= exit_comm
                ev = OrderEvent(
                    order_id=oid, symbol=req.symbol, side=req.side, status=OrderStatus.FILLED,
                    filled_price=fill_px, filled_quantity=exec_qty, unfilled_quantity=0,
                    cum_filled_quantity=exec_qty, requested_price=float(req.price or fill_px),
                    requested_quantity=req.quantity, dt=dt, submitted_at=dt,
                    commission=exit_comm, net_pnl=-exit_comm, tag=req.tag, strategy_id=req.strategy_id,
                )
            else:
                entry_comm = comm_side * exec_qty
                self._cash -= entry_comm
                if pos is not None and pos.direction == req_dir:
                    tot_qty = pos.quantity + exec_qty
                    pos.avg_price = ((pos.avg_price * pos.quantity) + (fill_px * exec_qty)) / tot_qty if tot_qty > 0 else fill_px
                    pos.quantity = tot_qty
                    pos.current_price = fill_px
                    pos.high_water_mark = max(pos.high_water_mark, fill_px)
                    pos.low_water_mark = min(pos.low_water_mark, fill_px) if pos.low_water_mark > 0.0 else fill_px
                    if req.strategy_id and not pos.strategy_id:
                        pos.strategy_id = req.strategy_id
                else:
                    self._positions[req.symbol] = Position(
                        symbol=req.symbol, quantity=exec_qty, avg_price=fill_px,
                        current_price=fill_px, high_water_mark=fill_px, low_water_mark=fill_px,
                        entry_dt=dt, strategy_id=req.strategy_id, asset_class="US_FUTURE",
                        venue="CME", contract_multiplier=pv, direction=req_dir,
                    )
                ev = OrderEvent(
                    order_id=oid, symbol=req.symbol, side=req.side, status=OrderStatus.FILLED,
                    filled_price=fill_px, filled_quantity=exec_qty, unfilled_quantity=0,
                    cum_filled_quantity=exec_qty, requested_price=float(req.price or fill_px),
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
            if req.order_type in (OrderType.LIMIT, OrderType.STOP, OrderType.STOP_LIMIT):
                ev = OrderEvent(
                    order_id=oid, symbol=req.symbol, side=req.side, status=OrderStatus.PENDING,
                    unfilled_quantity=req.quantity,
                    requested_price=float(req.stop_price or req.price or 0.0),
                    requested_quantity=req.quantity, dt=dt, submitted_at=dt,
                    tag=req.tag, strategy_id=req.strategy_id,
                )
                with self._lock:
                    self._pending_orders[oid] = ev
                    self._order_dates[oid] = datetime.now(_KST).strftime("%Y%m%d")
                emit_order_event(self._callbacks, ev, logger)
                return ev
            ref_px = float(req.price or self._latest_prices.get(req.symbol, 0.0))
            slip = 0.25 if req.side == OrderSide.BUY else -0.25
            fill_px = round_cme_tick(ref_px + slip, side=req.side.value)
            return self._apply_local_fill(oid, req, fill_px, dt)

        pre_unpaid_qty = -1
        if req.order_type == OrderType.MARKET:
            pre_ok, pre_rows = self.inquire_unpaid_positions_checked()
            if pre_ok:
                pre_unpaid_qty = sum(
                    int(float(r.get("ustl_qty") or r.get("USTL_QTY") or 0))
                    for r in pre_rows
                    if str(r.get("ovrs_futr_fx_pdno") or r.get("OVRS_FUTR_FX_PDNO") or "").strip() == req.symbol
                )

        data = self._rest_post(PATH_ORDER, TR_ORDER, payload)
        if str(data.get("rt_cd", "")) != "0":
            ev = make_reject_event(req, dt, f"KIS_REJECT:{data.get('msg_cd')}:{data.get('msg1')}", order_id=oid)
            emit_order_event(self._callbacks, ev, logger)
            return ev

        out = data.get("output") or {}
        odno = str(out.get("ODNO") or out.get("odno") or oid).strip()
        ord_dt = str(out.get("ORD_DT") or out.get("ord_dt") or "").strip() or datetime.now(_KST).strftime("%Y%m%d")
        with self._lock:
            self._order_dates[odno] = ord_dt
        if req.order_type == OrderType.MARKET:
            fill_info = await self._lookup_actual_fill_async(odno)
            if fill_info is not None:
                fill_px, fill_qty = fill_info
                if fill_qty <= 0 or fill_px <= 0.0:
                    ev = make_reject_event(req, dt, f"IOC_UNFILLED:{odno}", order_id=odno)
                    emit_order_event(self._callbacks, ev, logger)
                    return ev
                return self._apply_local_fill(odno, req, fill_px, dt, fill_qty=fill_qty)
            if pre_unpaid_qty >= 0:
                post_ok, post_rows = self.inquire_unpaid_positions_checked()
                if post_ok:
                    sym_rows = [
                        r for r in post_rows
                        if str(r.get("ovrs_futr_fx_pdno") or r.get("OVRS_FUTR_FX_PDNO") or "").strip() == req.symbol
                    ]
                    post_unpaid_qty = sum(int(float(r.get("ustl_qty") or r.get("USTL_QTY") or 0)) for r in sym_rows)
                    delta = (post_unpaid_qty - pre_unpaid_qty) if req.is_entry else (pre_unpaid_qty - post_unpaid_qty)
                    if delta > 0:
                        raw_est = None
                        if sym_rows:
                            last_r = sym_rows[-1]
                            price_keys = (
                                ("pchs_avg_pric", "PCHS_AVG_PRIC", "avg_pric", "AVG_PRIC", "now_pric", "NOW_PRIC")
                                if (req.is_entry and not req.reduce_only)
                                else ("now_pric", "NOW_PRIC")
                            )
                            for pk in price_keys:
                                if last_r.get(pk) not in (None, ""):
                                    raw_est = last_r.get(pk)
                                    break
                        try:
                            est_px = float(raw_est or 0.0)
                        except (TypeError, ValueError):
                            est_px = 0.0
                        if est_px <= 0.0:
                            est_px = float(req.price or self._latest_prices.get(req.symbol, 0.0) or 0.0)
                        fill_px = round_cme_tick(est_px, side=req.side.value)
                        logger.warning("OTFM1412R confirmed MARKET ODNO=%s fill via unpaid delta=%d @ %.2f", odno, delta, fill_px)
                        return self._apply_local_fill(odno, req, fill_px, dt, fill_qty=min(req.quantity, delta))
            logger.critical("OTFM3122R/OTFM3120R/OTFM1412R could not verify fill for MARKET ODNO=%s; rejecting instead of fabricating fill!", odno)
            ev = make_reject_event(req, dt, f"FILL_UNVERIFIED:{odno}", order_id=odno)
            emit_order_event(self._callbacks, ev, logger)
            return ev

        ev = OrderEvent(
            order_id=odno, symbol=req.symbol, side=req.side, status=OrderStatus.PENDING,
            unfilled_quantity=req.quantity, requested_price=float(req.stop_price or req.price or 0.0),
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

        ord_dt = orgn_ord_dt or self._order_dates.get(order_id) or datetime.now(_KST).strftime("%Y%m%d")
        payload = build_cancel_payload(self.cano, self.acnt_prdt_cd, ord_dt, order_id, symbol, qty, mode="CANCEL")
        data = self._rest_post(PATH_RVSECNCL, TR_CANCEL, payload)
        ok = str(data.get("rt_cd", "")) == "0"
        if not ok and orgn_ord_dt is None:
            q_ok, open_rows = self.inquire_daily_orders_checked(open_only=True)
            if q_ok:
                for r in open_rows:
                    r_odno = str(r.get("odno") or r.get("ODNO") or "").strip()
                    if r_odno == order_id:
                        r_dt = str(r.get("ord_dt") or r.get("ORD_DT") or "").strip()
                        if r_dt and r_dt != ord_dt:
                            with self._lock:
                                self._order_dates[order_id] = r_dt
                            retry_payload = build_cancel_payload(
                                self.cano, self.acnt_prdt_cd, r_dt, order_id, symbol, qty, mode="CANCEL"
                            )
                            retry_data = self._rest_post(PATH_RVSECNCL, TR_CANCEL, retry_payload)
                            ok = str(retry_data.get("rt_cd", "")) == "0"
                        break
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
            self._last_sync_orders_ok = True
            return list(self._pending_orders.values())
        ok, rows = self.inquire_daily_orders_checked(open_only=True)
        self._last_sync_orders_ok = ok
        if not ok:
            logger.warning("OTFM3120R failed during sync_open_orders; preserving existing pending order cache")
            return list(self._pending_orders.values())
        events: List[OrderEvent] = []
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

    async def emergency_kill_switch(self, reason: str = "EMERGENCY_KILL_SWITCH") -> Dict[str, Any]:
        """
        REAL emergency kill switch:
        1. Locks broker against any new non-reduce-only entries.
        2. Cancels ALL open orders (local + remote OTFM3120R -> OTFM3003U) and verifies cancellation.
        3. Flattens ALL open positions (local + untracked remote OTFM1412R without double-closing).
        """
        logger.critical("🚨 EMERGENCY KILL SWITCH ACTIVATED: %s", reason)
        self._killed = True
        cancelled_ids: List[str] = []
        flattened: List[str] = []
        uncancelled_map: Dict[str, str] = {}
        orders_query_failed = False

        # 1. Cancel local pending orders and record any uncancelled IDs/symbols
        for oid, ev in list(self._pending_orders.items()):
            q = ev.unfilled_quantity or ev.requested_quantity
            if await self.cancel_order(oid, symbol=ev.symbol, qty=q):
                cancelled_ids.append(oid)
            else:
                uncancelled_map[oid] = ev.symbol

        # 2. Verify & cancel any remote open orders (in real mode)
        if not self.dry_run:
            orders_ok, open_rows = self.inquire_daily_orders_checked(open_only=True)
            if not orders_ok:
                orders_query_failed = True
                logger.critical("Kill switch TR_DAILY_ORDERS query failed — aborting MARKET flattens to avoid double-fill flip!")
            else:
                still_open_ids = {str(r.get("odno") or r.get("ODNO") or "").strip() for r in open_rows}
                for oid in list(uncancelled_map.keys()):
                    if oid not in still_open_ids:
                        uncancelled_map.pop(oid, None)
                for row in open_rows:
                    odno = str(row.get("odno") or row.get("ODNO") or "").strip()
                    sym = str(row.get("ovrs_futr_fx_pdno") or row.get("OVRS_FUTR_FX_PDNO") or "").strip()
                    qty = int(float(row.get("nccs_qty") or row.get("NCCS_QTY") or row.get("fm_ord_qty") or row.get("FM_ORD_QTY") or 1))
                    ord_dt = str(row.get("ord_dt") or row.get("ORD_DT") or self._order_dates.get(odno) or datetime.now(_KST).strftime("%Y%m%d")).strip()
                    if not odno or odno in cancelled_ids:
                        continue
                    if await self.cancel_order(odno, symbol=sym, qty=qty, orgn_ord_dt=ord_dt):
                        cancelled_ids.append(odno)
                        uncancelled_map.pop(odno, None)
                    else:
                        uncancelled_map[odno] = sym

        uncancelled_orders = list(uncancelled_map.keys())
        uncancelled_symbols = {s for s in uncancelled_map.values() if s}

        if self.dry_run or not orders_query_failed:
            # 3. Flatten all local positions (refusing any symbol with verified uncancelled resting orders)
            skip_step4_symbols: set[str] = set()
            for sym, pos in list(self._positions.items()):
                orig_qty = int(pos.quantity)
                if orig_qty <= 0:
                    continue
                if sym in uncancelled_symbols:
                    logger.critical(
                        "Kill switch skipped local flatten %s x%d — uncancelled open orders remain (%s)!",
                        sym, orig_qty, uncancelled_orders,
                    )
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
                    logger.critical("Kill switch local flatten %s x%d returned FILL_UNVERIFIED — blocking Step 4 duplicate flatten!", sym, orig_qty)
                    skip_step4_symbols.add(sym)
                else:
                    logger.critical("Kill switch failed local flatten %s x%d: %s", sym, orig_qty, ev.message)

            # 4. Flatten any untracked or still-open remote positions (excluding fully/unverified Step 3 symbols & uncancelled stops)
            if not self.dry_run:
                _, unpaid_rows = self.inquire_unpaid_positions_checked()
                for row in unpaid_rows:
                    sym = str(row.get("ovrs_futr_fx_pdno") or row.get("OVRS_FUTR_FX_PDNO") or "").strip()
                    qty = int(float(row.get("ustl_qty") or row.get("USTL_QTY") or 0))
                    if not sym or qty <= 0 or sym in skip_step4_symbols or sym in uncancelled_symbols:
                        continue
                    sll_buy = str(row.get("sll_buy_dvsn_cd") or row.get("SLL_BUY_DVSN_CD") or "").strip()
                    if sll_buy == "02":
                        close_side = OrderSide.SELL
                    elif sll_buy == "01":
                        close_side = OrderSide.BUY
                    else:
                        logger.critical("Kill switch skipped remote %s with unknown sll_buy_dvsn_cd=%r", sym, sll_buy)
                        continue
                    ref_px = float(row.get("now_pric") or row.get("NOW_PRIC") or self._latest_prices.get(sym, 0.0) or 0.0)
                    req = OrderRequest(
                        symbol=sym, side=close_side, order_type=OrderType.MARKET,
                        quantity=qty, price=ref_px, tag=reason, created_at=self.clock.now(),
                        asset_class="US_FUTURE", is_entry=False, reduce_only=True,
                    )
                    ev_rem = await self.submit_order(req)
                    if ev_rem.status == OrderStatus.FILLED and ev_rem.filled_quantity > 0:
                        flattened.append(f"REMOTE:{sym}:{close_side.value}:{ev_rem.filled_quantity}")
                    else:
                        logger.critical("Kill switch failed remote flatten %s x%d: %s", sym, qty, ev_rem.message)

        return {
            "reason": reason,
            "cancelled_orders": cancelled_ids,
            "flattened_positions": flattened,
            "uncancelled_orders": uncancelled_orders,
            "orders_query_failed": orders_query_failed,
        }
