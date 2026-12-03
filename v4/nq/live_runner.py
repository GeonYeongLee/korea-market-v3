"""
Live Trading Orchestrator for NQ Quad-Alpha V1 (IBKR TWS 1m Feed + KIS Overseas Futures Broker).
Reuses `CausalFeatureTracker` & `NqQuadAlphaStrategy` for 1:1 parity with the backtester,
plus `JsonPositionStore`, `JsonlAuditSink`, `DailyRiskGuard`, and emergency kill-switch handling.
"""
from __future__ import annotations

import logging
import logging.handlers
import signal
from dataclasses import dataclass, field
from datetime import datetime
from pathlib import Path
from typing import Any, Dict, List, Optional
from zoneinfo import ZoneInfo

import pandas as pd

from core import telemetry
from v4.adapters.ibkr import IbkrFuturesFeed, resolve_cme_front_month
from v4.adapters.kis_futures import KisFuturesLiveBrokerAdapter
from v4.audit_sink import JsonlAuditSink, NullAuditSink
from v4.interfaces import IAuditSink, IPositionStore
from v4.models import BarCloseEvent, MinuteBar, OrderRequest, OrderSide, OrderStatus, OrderType
from v4.nq.data_loader import BarFeatureSnapshot, CausalFeatureTracker
from v4.nq.models import NqQuadConfig, allocate_nq_mnq_contracts, round_cme_tick
from v4.nq.strategies.base import EngineSignal
from v4.nq.strategies.quad_alpha import NqQuadAlphaStrategy
from v4.position_store import JsonPositionStore
from v4.risk import DailyRiskGuard

logger = logging.getLogger("korea_market.v4.nq.live_runner")

_ET = ZoneInfo("US/Eastern")
_KST = ZoneInfo("Asia/Seoul")


def _to_et_kst(dt: datetime) -> tuple[datetime, datetime]:
    et_dt = dt.astimezone(_ET) if dt.tzinfo is not None else dt.replace(tzinfo=_ET)
    return et_dt, et_dt.astimezone(_KST)


def configure_nq_live_logging(log_dir: Path = Path("logs"), level: int = logging.INFO) -> Path:
    """Configures UTF-8 rotating/daily file logging + console logging for NQ live execution."""
    log_dir = Path(log_dir)
    log_dir.mkdir(parents=True, exist_ok=True)
    log_path = log_dir / f"nq_live_{datetime.now(_KST).strftime('%Y%m%d')}.log"

    root_logger = logging.getLogger()
    if root_logger.level == logging.NOTSET or root_logger.level > level:
        root_logger.setLevel(level)

    fmt = logging.Formatter("%(asctime)s [%(levelname)s] [%(name)s] %(message)s", datefmt="%Y-%m-%d %H:%M:%S")
    existing = [h for h in root_logger.handlers if getattr(h, "_nq_live_log_path", None) == str(log_path)]
    if not existing:
        fh = logging.handlers.TimedRotatingFileHandler(
            log_path, when="midnight", interval=1, backupCount=30, encoding="utf-8"
        )
        fh.setLevel(level)
        fh.setFormatter(fmt)
        setattr(fh, "_nq_live_handler", True)
        setattr(fh, "_nq_live_log_path", str(log_path))
        root_logger.addHandler(fh)

    if not any(isinstance(h, logging.StreamHandler) and not isinstance(h, logging.FileHandler) for h in root_logger.handlers):
        sh = logging.StreamHandler()
        sh.setLevel(level)
        sh.setFormatter(fmt)
        setattr(sh, "_nq_live_stream_handler", True)
        root_logger.addHandler(sh)

    return log_path


@dataclass(slots=True)
class LegOrderResult:
    filled_nq: int
    filled_mnq: int
    avg_fill_price: float
    realized_pnl: float
    any_filled: bool
    all_filled: bool
    rejected_legs: List[str] = field(default_factory=list)


@dataclass(slots=True)
class ActiveLiveTrade:
    signal: EngineSignal
    entry_cme_date: str
    entry_price: float
    tp_price: float
    nq_qty: int
    mnq_qty: int
    nq_symbol: str
    mnq_symbol: str
    bars_held: int = 0
    stop_order_ids: Dict[str, str] = field(default_factory=dict)
    exit_fail_count: int = 0


class NqLiveTradingRunner:
    """Drives NQ Quad-Alpha V1 in real time from IBKR 1m bars -> KIS Overseas Futures orders."""

    def __init__(
        self,
        feed: IbkrFuturesFeed,
        broker: KisFuturesLiveBrokerAdapter,
        config: Optional[NqQuadConfig] = None,
        audit_sink: Optional[IAuditSink] = None,
        position_store: Optional[IPositionStore] = None,
    ) -> None:
        self.feed = feed
        self.broker = broker
        self.cfg = config or NqQuadConfig()
        self.strategy = NqQuadAlphaStrategy(self.cfg)
        self.tracker = CausalFeatureTracker()
        self.risk_guard = DailyRiskGuard(max_daily_loss=self.cfg.daily_loss_limit_usd, max_consecutive_losses=999)
        self.audit_sink: IAuditSink = audit_sink if audit_sink is not None else NullAuditSink()
        self.position_store = position_store

        self.nq_symbol, _ = resolve_cme_front_month("NQ")
        self.mnq_symbol, _ = resolve_cme_front_month("MNQ")
        self._cur_cme_date: Optional[str] = None
        self._daily_counts: Dict[str, int] = {}
        self._daily_pnl: float = 0.0
        self._bars_since_exit: int = 999
        self._active_trade: Optional[ActiveLiveTrade] = None
        self._external_position_block: bool = False
        self._consecutive_watchdog_alerts: int = 0
        self._running: bool = False

    def warmup_from_bars(self, bars: List[MinuteBar]) -> Optional[BarFeatureSnapshot]:
        last_snap: Optional[BarFeatureSnapshot] = None
        for b in bars:
            last_snap = self.tracker.update(b.dt, b.open, b.high, b.low, b.close, float(b.volume))
        if last_snap is not None:
            self._cur_cme_date = last_snap.cme_date
            last_et, last_kst = _to_et_kst(bars[-1].dt)
            logger.info(
                "NQ Warmup complete | bars=%d | cme_date=%s | last_ET=%s | last_KST=%s | atr_5d=%.2f | atr_14d=%.2f | sma20_d=%.2f",
                len(bars),
                last_snap.cme_date,
                last_et.strftime("%Y-%m-%d %H:%M %Z"),
                last_kst.strftime("%Y-%m-%d %H:%M KST"),
                last_snap.atr_5d,
                last_snap.atr_14d,
                last_snap.sma20_d,
            )
            self.audit_sink.emit(
                "NQ_WARMUP",
                last_et,
                bars=len(bars),
                cme_date=last_snap.cme_date,
                last_et=last_et.isoformat(),
                last_kst=last_kst.isoformat(),
                atr_5d=round(last_snap.atr_5d, 4),
                atr_14d=round(last_snap.atr_14d, 4),
                sma20_d=round(last_snap.sma20_d, 4),
            )
        else:
            logger.warning("NQ Warmup returned 0 bars; indicators not yet initialized.")
        return last_snap

    def _reset_session_if_needed(self, cme_date: str, event_dt: Optional[datetime] = None) -> bool:
        rolled_contract = False
        if self._cur_cme_date != cme_date:
            prev_date = self._cur_cme_date
            self._cur_cme_date = cme_date
            self._daily_counts.clear()
            self._daily_pnl = 0.0
            self.risk_guard.on_day_open(datetime.strptime(cme_date, "%Y-%m-%d").date())
            ts = event_dt or datetime.now(_ET)
            et_dt, kst_dt = _to_et_kst(ts)
            if self._active_trade is None:
                new_nq, _ = resolve_cme_front_month("NQ")
                new_mnq, _ = resolve_cme_front_month("MNQ")
                if new_nq != self.nq_symbol or new_mnq != self.mnq_symbol:
                    logger.info(
                        "CME Front-Month Rollover: %s/%s -> %s/%s",
                        self.nq_symbol, self.mnq_symbol, new_nq, new_mnq,
                    )
                    self.audit_sink.emit(
                        "NQ_CONTRACT_ROLLOVER",
                        et_dt,
                        prev_nq=self.nq_symbol,
                        prev_mnq=self.mnq_symbol,
                        new_nq=new_nq,
                        new_mnq=new_mnq,
                    )
                    self.nq_symbol = new_nq
                    self.mnq_symbol = new_mnq
                    rolled_contract = True
            logger.info(
                "NQ Session rollover: %s -> %s | daily_pnl reset to $0.00 | ET=%s | KST=%s",
                prev_date or "INIT",
                cme_date,
                et_dt.strftime("%Y-%m-%d %H:%M %Z"),
                kst_dt.strftime("%Y-%m-%d %H:%M KST"),
            )
            self.audit_sink.emit(
                "NQ_SESSION_OPEN",
                et_dt,
                prev_cme_date=prev_date,
                cme_date=cme_date,
                kst_time=kst_dt.isoformat(),
            )
        return rolled_contract

    def _sync_position_store(self) -> None:
        if self.position_store is None:
            return
        positions = self.broker.get_positions()
        if self._active_trade is not None:
            tr = self._active_trade
            sig = tr.signal
            trade_meta: Dict[str, Any] = {
                "engine": sig.engine,
                "direction": sig.direction,
                "entry_cme_date": tr.entry_cme_date,
                "entry_price": tr.entry_price,
                "sl_dist": sig.sl_dist,
                "tp_dist": sig.tp_dist,
                "tp_price": tr.tp_price,
                "max_hold": sig.max_hold,
                "eod_time": sig.eod_time,
                "allow_overnight": sig.allow_overnight,
                "decay_start": sig.decay_start,
                "decay_floor": sig.decay_floor,
                "risk_usd": sig.risk_usd,
                "max_mnq_equiv": sig.max_mnq_equiv,
                "bars_held": tr.bars_held,
                "stop_order_ids": dict(tr.stop_order_ids),
                "nq_symbol": tr.nq_symbol,
                "mnq_symbol": tr.mnq_symbol,
            }
            for sym in (tr.nq_symbol, tr.mnq_symbol):
                if sym in positions:
                    positions[sym].strategy_id = "nq_quad_alpha_v1"
                    positions[sym].metadata["nq_trade"] = dict(trade_meta)
        self.position_store.save(positions)

    def reconcile_startup_state(self) -> None:
        """Restores open active NQ/MNQ positions from broker/ledger after restart, or blocks external holdings."""
        positions = self.broker.reconcile_remote_positions(self.position_store)
        if not positions:
            self._active_trade = None
            self._external_position_block = False
            return

        nq_positions = {s: p for s, p in positions.items() if isinstance(p.metadata.get("nq_trade"), dict)}
        ext_positions = [s for s in positions if s not in nq_positions]
        if ext_positions or not nq_positions:
            self._external_position_block = True
            logger.critical(
                "UNMANAGED OPEN FUTURES POSITIONS DETECTED ON STARTUP: %s — blocking new entries!",
                list(positions.keys()),
            )
            self.audit_sink.emit("NQ_UNMANAGED_POSITION", datetime.now(_ET), symbols=list(positions.keys()))
            return

        sample_pos = next(iter(nq_positions.values()))
        meta = dict(sample_pos.metadata["nq_trade"])
        nq_sym = str(meta.get("nq_symbol") or self.nq_symbol)
        mnq_sym = str(meta.get("mnq_symbol") or self.mnq_symbol)
        nq_qty = positions[nq_sym].quantity if nq_sym in positions else 0
        mnq_qty = positions[mnq_sym].quantity if mnq_sym in positions else 0
        # Handle any fallback NQ/MNQ symbols matching prefixes
        for sym, pos in nq_positions.items():
            if sym not in (nq_sym, mnq_sym):
                if sym.upper().startswith("MNQ"):
                    mnq_sym, mnq_qty = sym, pos.quantity
                elif sym.upper().startswith("NQ"):
                    nq_sym, nq_qty = sym, pos.quantity

        sig = EngineSignal(
            engine=str(meta["engine"]),
            direction=int(meta["direction"]),
            sl_dist=float(meta["sl_dist"]),
            tp_dist=float(meta["tp_dist"]),
            max_hold=int(meta["max_hold"]),
            eod_time=str(meta["eod_time"]),
            allow_overnight=bool(meta["allow_overnight"]),
            decay_start=meta.get("decay_start"),
            decay_floor=float(meta.get("decay_floor", 1.0)),
            risk_usd=float(meta.get("risk_usd", 1000.0)),
            max_mnq_equiv=int(meta.get("max_mnq_equiv", 15)),
        )
        self._active_trade = ActiveLiveTrade(
            signal=sig,
            entry_cme_date=str(meta["entry_cme_date"]),
            entry_price=float(meta.get("entry_price") or sample_pos.avg_price),
            tp_price=float(meta["tp_price"]),
            nq_qty=nq_qty,
            mnq_qty=mnq_qty,
            nq_symbol=nq_sym,
            mnq_symbol=mnq_sym,
            bars_held=int(meta.get("bars_held", 0)),
            stop_order_ids=dict(meta.get("stop_order_ids") or {}),
        )
        self._external_position_block = False
        logger.info(
            "NQ RESTORED ACTIVE TRADE [%s] dir=%s | NQ=%s x%d | MNQ=%s x%d | entry=%.2f | TP=%.2f | stops=%s",
            sig.engine,
            "LONG" if sig.direction > 0 else "SHORT",
            nq_sym, nq_qty, mnq_sym, mnq_qty,
            self._active_trade.entry_price,
            self._active_trade.tp_price,
            self._active_trade.stop_order_ids,
        )
        self.audit_sink.emit(
            "NQ_POSITION_RESTORED",
            datetime.now(_ET),
            engine=sig.engine,
            nq_qty=nq_qty,
            mnq_qty=mnq_qty,
            entry_price=self._active_trade.entry_price,
            tp_price=self._active_trade.tp_price,
        )

    async def _submit_leg_orders(
        self,
        side: OrderSide,
        nq_qty: int,
        mnq_qty: int,
        price: float,
        tag: str,
        dt: datetime,
        is_entry: bool,
        reduce_only: bool,
        nq_symbol: Optional[str] = None,
        mnq_symbol: Optional[str] = None,
    ) -> LegOrderResult:
        nq_sym = nq_symbol or self.nq_symbol
        mnq_sym = mnq_symbol or self.mnq_symbol
        bal = self.broker.get_balance()
        et_dt, _ = _to_et_kst(dt)

        filled_nq = 0
        filled_mnq = 0
        weighted_px = 0.0
        total_w = 0
        net_pnl_sum = 0.0
        requested_legs = 0
        filled_legs = 0
        rejected_legs: List[str] = []

        for is_nq, sym, qty in ((True, nq_sym, nq_qty), (False, mnq_sym, mnq_qty)):
            if qty <= 0:
                continue
            requested_legs += 1
            req = OrderRequest(
                symbol=sym,
                side=side,
                order_type=OrderType.MARKET,
                quantity=qty,
                price=price,
                tag=tag,
                created_at=dt,
                strategy_id="nq_quad_alpha_v1",
                asset_class="US_FUTURE",
                is_entry=is_entry,
                reduce_only=reduce_only,
            )
            if not self.risk_guard.validate_order(req, bal):
                logger.warning("RiskGuard blocked order %s %s x%d", sym, side.value, qty)
                rejected_legs.append(f"{sym}:RISK_GUARD_BLOCKED")
                self.audit_sink.emit(
                    "NQ_ORDER",
                    et_dt,
                    symbol=sym,
                    side=side.value,
                    qty=qty,
                    status="BLOCKED",
                    filled_price=0.0,
                    net_pnl=0.0,
                    tag=tag,
                )
                continue

            ev = await self.broker.submit_order(req)
            if ev.status == OrderStatus.FILLED and ev.filled_quantity > 0:
                net_pnl_sum += ev.net_pnl
                exec_q = ev.filled_quantity
                w = (10 if is_nq else 1) * exec_q
                weighted_px += ev.filled_price * w
                total_w += w
                if is_nq:
                    filled_nq += exec_q
                else:
                    filled_mnq += exec_q
                if exec_q >= qty:
                    filled_legs += 1
                else:
                    rejected_legs.append(f"{sym}:PARTIAL_{exec_q}/{qty}")
            else:
                rejected_legs.append(f"{sym}:{ev.status.value}:{ev.message}")

            self.audit_sink.emit(
                "NQ_ORDER",
                et_dt,
                symbol=sym,
                side=side.value,
                qty=qty,
                filled_qty=ev.filled_quantity,
                status=ev.status.value,
                filled_price=ev.filled_price,
                net_pnl=ev.net_pnl,
                order_id=ev.order_id,
                tag=tag,
                message=ev.message,
            )

        avg_px = round_cme_tick(weighted_px / total_w, "BUY", round_mode="nearest") if total_w > 0 else round_cme_tick(price, side.value)
        any_filled = (filled_nq + filled_mnq) > 0
        all_filled = requested_legs > 0 and filled_legs == requested_legs and not rejected_legs
        return LegOrderResult(
            filled_nq=filled_nq,
            filled_mnq=filled_mnq,
            avg_fill_price=avg_px,
            realized_pnl=net_pnl_sum,
            any_filled=any_filled,
            all_filled=all_filled,
            rejected_legs=rejected_legs,
        )

    async def _submit_protective_stops(self, tr: ActiveLiveTrade, sl_price: float, dt: datetime) -> None:
        stop_side = OrderSide.SELL if tr.signal.direction > 0 else OrderSide.BUY
        et_dt, _ = _to_et_kst(dt)
        for sym, qty in ((tr.nq_symbol, tr.nq_qty), (tr.mnq_symbol, tr.mnq_qty)):
            if qty <= 0:
                continue
            req = OrderRequest(
                symbol=sym,
                side=stop_side,
                order_type=OrderType.STOP,
                quantity=qty,
                price=sl_price,
                stop_price=sl_price,
                tag=f"PROTECT_SL_{tr.signal.engine}",
                created_at=dt,
                strategy_id="nq_quad_alpha_v1",
                asset_class="US_FUTURE",
                is_entry=False,
                reduce_only=True,
            )
            ev = await self.broker.submit_order(req)
            if ev.status in (OrderStatus.PENDING, OrderStatus.FILLED) and ev.order_id:
                tr.stop_order_ids[sym] = ev.order_id
            else:
                logger.warning("Failed to place protective STOP %s x%d @ %.2f: %s", sym, qty, sl_price, ev.message)
            self.audit_sink.emit(
                "NQ_ORDER",
                et_dt,
                symbol=sym,
                side=stop_side.value,
                order_type="STOP",
                qty=qty,
                stop_price=sl_price,
                status=ev.status.value,
                order_id=ev.order_id,
                tag=req.tag,
            )

    async def _close_active_trade(self, reason: str, price: float, dt: datetime) -> None:
        tr = self._active_trade
        if tr is None:
            return
        et_dt, kst_dt = _to_et_kst(dt)

        # 1. Cancel any resting protective STOP orders first
        for sym, oid in list(tr.stop_order_ids.items()):
            leg_qty = tr.nq_qty if sym == tr.nq_symbol else tr.mnq_qty
            try:
                ok = await self.broker.cancel_order(oid, symbol=sym, qty=max(1, leg_qty))
                if ok:
                    tr.stop_order_ids.pop(sym, None)
            except Exception as exc:
                logger.warning("Failed cancelling protective stop %s (%s): %s", oid, sym, exc)

        # 2. In real mode, check remote unpaid positions so we never double-close an already-stopped leg
        close_nq_qty = tr.nq_qty
        close_mnq_qty = tr.mnq_qty
        if not self.broker.dry_run:
            try:
                rows = self.broker.inquire_unpaid_positions()
                remote_qty: Dict[str, int] = {}
                for r in rows:
                    s = str(r.get("ovrs_futr_fx_pdno") or r.get("OVRS_FUTR_FX_PDNO") or "").strip()
                    q = int(float(r.get("ustl_qty") or r.get("USTL_QTY") or 0))
                    if s and q > 0:
                        remote_qty[s] = remote_qty.get(s, 0) + q
                close_nq_qty = min(tr.nq_qty, remote_qty.get(tr.nq_symbol, 0))
                close_mnq_qty = min(tr.mnq_qty, remote_qty.get(tr.mnq_symbol, 0))
                if close_nq_qty == 0 and close_mnq_qty == 0:
                    logger.info("Remote positions for %s already closed (exchange stop likely filled); syncing ledger.", tr.signal.engine)
                    self.broker.reconcile_remote_positions(self.position_store)
                    self._active_trade = None
                    self._bars_since_exit = 0
                    self._sync_position_store()
                    self.audit_sink.emit(
                        "NQ_EXIT_SIGNAL",
                        et_dt,
                        reason="EXCHANGE_STOP_ALREADY_FILLED",
                        engine=tr.signal.engine,
                        direction="LONG" if tr.signal.direction > 0 else "SHORT",
                        exit_price=price,
                        bars_held=tr.bars_held,
                        realized_pnl=0.0,
                        daily_pnl=round(self._daily_pnl, 2),
                        kst_time=kst_dt.isoformat(),
                    )
                    return
            except Exception as exc:
                logger.warning("Remote position check before close failed (%s); closing tracked qty.", exc)

        exit_side = OrderSide.SELL if tr.signal.direction > 0 else OrderSide.BUY
        res = await self._submit_leg_orders(
            exit_side,
            close_nq_qty,
            close_mnq_qty,
            price,
            reason,
            dt,
            is_entry=False,
            reduce_only=True,
            nq_symbol=tr.nq_symbol,
            mnq_symbol=tr.mnq_symbol,
        )
        self._daily_pnl += res.realized_pnl
        if res.any_filled:
            self.risk_guard.on_trade_completed(res.realized_pnl)

        rem_nq = max(0, close_nq_qty - res.filled_nq)
        rem_mnq = max(0, close_mnq_qty - res.filled_mnq)
        if not res.all_filled and (rem_nq > 0 or rem_mnq > 0):
            tr.nq_qty = rem_nq
            tr.mnq_qty = rem_mnq
            tr.exit_fail_count += 1
            self._sync_position_store()
            logger.critical(
                "NQ EXIT FAILED [%s] engine=%s | remaining NQ=%d MNQ=%d | fail_count=%d | rejected=%s",
                reason, tr.signal.engine, rem_nq, rem_mnq, tr.exit_fail_count, res.rejected_legs,
            )
            self.audit_sink.emit(
                "NQ_EXIT_FAILED",
                et_dt,
                reason=reason,
                engine=tr.signal.engine,
                rem_nq=rem_nq,
                rem_mnq=rem_mnq,
                fail_count=tr.exit_fail_count,
                rejected=res.rejected_legs,
            )
            if tr.exit_fail_count >= 2:
                await self.broker.emergency_kill_switch(f"CONSECUTIVE_EXIT_FAILURE:{reason}")
                if self.broker.get_positions():
                    self._external_position_block = True
                self._active_trade = None
                self._sync_position_store()
            return

        logger.info(
            "NQ EXIT [%s] engine=%s | dir=%s | px=%.2f | bars_held=%d | realized=$%+.2f | daily_pnl=$%+.2f | ET=%s | KST=%s",
            reason,
            tr.signal.engine,
            "LONG" if tr.signal.direction > 0 else "SHORT",
            res.avg_fill_price if res.any_filled else price,
            tr.bars_held,
            res.realized_pnl,
            self._daily_pnl,
            et_dt.strftime("%H:%M %Z"),
            kst_dt.strftime("%H:%M KST"),
        )
        self.audit_sink.emit(
            "NQ_EXIT_SIGNAL",
            et_dt,
            reason=reason,
            engine=tr.signal.engine,
            direction="LONG" if tr.signal.direction > 0 else "SHORT",
            exit_price=res.avg_fill_price if res.any_filled else price,
            bars_held=tr.bars_held,
            realized_pnl=round(res.realized_pnl, 2),
            daily_pnl=round(self._daily_pnl, 2),
            kst_time=kst_dt.isoformat(),
        )
        self._active_trade = None
        self._bars_since_exit = 0
        self._sync_position_store()

    async def process_bar(self, bar: MinuteBar) -> None:
        self._consecutive_watchdog_alerts = 0
        self.broker.on_bar(bar)
        snap = self.tracker.update(bar.dt, bar.open, bar.high, bar.low, bar.close, float(bar.volume))
        if self._reset_session_if_needed(snap.cme_date, bar.dt):
            await self.feed.refresh_contract_if_rolled()
        et_dt, kst_dt = _to_et_kst(bar.dt)

        self.audit_sink.emit(
            "NQ_BAR",
            et_dt,
            symbol=bar.symbol,
            cme_date=snap.cme_date,
            et_time=et_dt.strftime("%Y-%m-%d %H:%M %Z"),
            kst_time=kst_dt.strftime("%Y-%m-%d %H:%M KST"),
            open=bar.open,
            high=bar.high,
            low=bar.low,
            close=bar.close,
            volume=bar.volume,
            has_position=self._active_trade is not None,
            daily_pnl=round(self._daily_pnl, 2),
        )
        if self._active_trade is not None or et_dt.minute % 15 == 0 or snap.time_str in ("09:30", "09:44", "16:00", "18:00"):
            logger.info(
                "NQ Bar %s | ET=%s | KST=%s | C=%.2f | pos=%s | daily_pnl=$%+.2f",
                snap.cme_date,
                et_dt.strftime("%H:%M %Z"),
                kst_dt.strftime("%H:%M KST"),
                bar.close,
                self._active_trade.signal.engine if self._active_trade else "FLAT",
                self._daily_pnl,
            )

        # 1. Manage Active Position Exit
        if self._active_trade is not None:
            tr = self._active_trade
            tr.bars_held += 1
            sig = tr.signal
            is_long = sig.direction > 0

            if not sig.allow_overnight:
                if snap.cme_date != tr.entry_cme_date or snap.time_str >= sig.eod_time:
                    await self._close_active_trade("EOD_EXIT", bar.open, bar.dt)
                    return
            else:
                if snap.cme_date != tr.entry_cme_date and sig.eod_time <= snap.time_str < "16:00":
                    await self._close_active_trade("ON_PREMACRO_EXIT", bar.open, bar.dt)
                    return

            if sig.decay_start is not None and tr.bars_held >= sig.decay_start:
                prog = min((tr.bars_held - sig.decay_start) / max(1.0, float(sig.max_hold - sig.decay_start)), 1.0)
                cur_sl_d = sig.sl_dist * (1.0 - (1.0 - sig.decay_floor) * prog)
            else:
                cur_sl_d = sig.sl_dist

            sl_lvl = round_cme_tick(tr.entry_price - cur_sl_d, "SELL") if is_long else round_cme_tick(tr.entry_price + cur_sl_d, "BUY")
            hsl = (bar.low <= sl_lvl) if is_long else (bar.high >= sl_lvl)
            htp = (bar.high >= tr.tp_price) if is_long else (bar.low <= tr.tp_price)

            if hsl:
                await self._close_active_trade("STOP_LOSS", sl_lvl, bar.dt)
                return
            if htp:
                await self._close_active_trade("LIMIT_TP", tr.tp_price, bar.dt)
                return
            if tr.bars_held >= sig.max_hold:
                await self._close_active_trade("TIME_CUT", bar.close, bar.dt)
                return
            if tr.bars_held % 5 == 0:
                self._sync_position_store()
            return

        # 2. Evaluate New Entry
        self._bars_since_exit += 1
        if self._external_position_block:
            return
        sig = self.strategy.evaluate_bar(
            snap,
            daily_counts=self._daily_counts,
            bars_since_exit=self._bars_since_exit,
            daily_pnl=self._daily_pnl,
            has_open_position=bool(self.broker.get_positions()),
        )
        if sig is None:
            return

        alloc = allocate_nq_mnq_contracts(
            sig.risk_usd,
            sig.sl_dist,
            max_mnq_equiv=sig.max_mnq_equiv,
            min_mnq_equiv=self.cfg.min_mnq_equiv,
            mnq_only=self.cfg.mnq_only,
        )
        side = OrderSide.BUY if sig.direction > 0 else OrderSide.SELL
        est_ep = round_cme_tick(bar.close + (0.25 if sig.direction > 0 else -0.25), side.value)
        est_tp = round_cme_tick(est_ep + sig.tp_dist, "SELL") if sig.direction > 0 else round_cme_tick(est_ep - sig.tp_dist, "BUY")
        est_sl = round_cme_tick(est_ep - sig.sl_dist, "SELL") if sig.direction > 0 else round_cme_tick(est_ep + sig.sl_dist, "BUY")

        logger.info(
            "NQ ENTRY SIGNAL [%s] %s | NQ=%d MNQ=%d | est_px=%.2f | SL=%.2f | TP=%.2f | risk=$%.2f | ET=%s | KST=%s",
            sig.engine,
            "LONG" if sig.direction > 0 else "SHORT",
            alloc.nq_contracts,
            alloc.mnq_contracts,
            est_ep,
            est_sl,
            est_tp,
            sig.risk_usd,
            et_dt.strftime("%H:%M %Z"),
            kst_dt.strftime("%H:%M KST"),
        )
        self.audit_sink.emit(
            "NQ_ENTRY_SIGNAL",
            et_dt,
            engine=sig.engine,
            direction="LONG" if sig.direction > 0 else "SHORT",
            nq_qty=alloc.nq_contracts,
            mnq_qty=alloc.mnq_contracts,
            est_entry=est_ep,
            sl_price=est_sl,
            tp_price=est_tp,
            risk_usd=round(sig.risk_usd, 2),
            kst_time=kst_dt.isoformat(),
        )

        # Pass raw bar.close so dry_run / broker applies 1-tick slippage once
        res = await self._submit_leg_orders(
            side,
            alloc.nq_contracts,
            alloc.mnq_contracts,
            bar.close,
            f"ENTRY_{sig.engine}",
            bar.dt,
            is_entry=True,
            reduce_only=False,
        )
        if not res.any_filled:
            logger.error("NQ ENTRY FAILED [%s]: all legs rejected (%s) — no position opened", sig.engine, res.rejected_legs)
            self.audit_sink.emit("NQ_ENTRY_FAILED", et_dt, engine=sig.engine, rejected=res.rejected_legs)
            return

        if not res.all_filled:
            logger.warning(
                "NQ ENTRY PARTIAL FILL [%s]: filled NQ=%d MNQ=%d | rejected=%s",
                sig.engine, res.filled_nq, res.filled_mnq, res.rejected_legs,
            )

        actual_ep = res.avg_fill_price
        tp_lvl = round_cme_tick(actual_ep + sig.tp_dist, "SELL") if sig.direction > 0 else round_cme_tick(actual_ep - sig.tp_dist, "BUY")
        sl_lvl_init = round_cme_tick(actual_ep - sig.sl_dist, "SELL") if sig.direction > 0 else round_cme_tick(actual_ep + sig.sl_dist, "BUY")

        self._daily_counts[sig.engine] = self._daily_counts.get(sig.engine, 0) + 1
        self._active_trade = ActiveLiveTrade(
            signal=sig,
            entry_cme_date=snap.cme_date,
            entry_price=actual_ep,
            tp_price=tp_lvl,
            nq_qty=res.filled_nq,
            mnq_qty=res.filled_mnq,
            nq_symbol=self.nq_symbol,
            mnq_symbol=self.mnq_symbol,
        )
        await self._submit_protective_stops(self._active_trade, sl_lvl_init, bar.dt)
        self._sync_position_store()

    async def run(self, dry_run: bool = True) -> None:
        self._running = True
        now_et, now_kst = _to_et_kst(datetime.now(_ET))
        logger.info(
            "NQ Live Runner START | profile=%s | risk_scale=%.2f | dry_run=%s | mnq_only=%s | NQ=%s | MNQ=%s | capital=$%.0f | daily_loss_limit=$%.0f | ET=%s | KST=%s",
            self.cfg.profile,
            self.cfg.risk_scale,
            dry_run,
            self.cfg.mnq_only,
            self.nq_symbol,
            self.mnq_symbol,
            self.cfg.initial_capital,
            self.cfg.daily_loss_limit_usd,
            now_et.strftime("%Y-%m-%d %H:%M %Z"),
            now_kst.strftime("%Y-%m-%d %H:%M KST"),
        )
        self.audit_sink.emit(
            "NQ_STARTUP",
            now_et,
            profile=self.cfg.profile,
            risk_scale=self.cfg.risk_scale,
            dry_run=dry_run,
            mnq_only=self.cfg.mnq_only,
            nq_symbol=self.nq_symbol,
            mnq_symbol=self.mnq_symbol,
            initial_capital=self.cfg.initial_capital,
            daily_loss_limit_usd=self.cfg.daily_loss_limit_usd,
            kst_time=now_kst.isoformat(),
        )
        await self.feed.start()
        warm_bars = await self.feed.fetch_warmup_bars(duration_str="25 D")
        self.warmup_from_bars(warm_bars)
        await self.broker.sync_open_orders()
        self.reconcile_startup_state()

        try:
            async for ev in self.feed.stream_events():
                if not self._running:
                    break
                if isinstance(ev, BarCloseEvent):
                    await self.process_bar(ev.bar)
        except Exception as exc:
            logger.exception("NQ Live Runner fatal error: %s", exc)
            self.audit_sink.emit("NQ_ERROR", datetime.now(_ET), error=repr(exc))
            raise
        finally:
            self._running = False
            stop_et, stop_kst = _to_et_kst(datetime.now(_ET))
            logger.info(
                "NQ Live Runner SHUTDOWN | daily_pnl=$%+.2f | ET=%s | KST=%s",
                self._daily_pnl,
                stop_et.strftime("%Y-%m-%d %H:%M %Z"),
                stop_kst.strftime("%Y-%m-%d %H:%M KST"),
            )
            self.audit_sink.emit(
                "NQ_SHUTDOWN",
                stop_et,
                daily_pnl=round(self._daily_pnl, 2),
                kst_time=stop_kst.isoformat(),
            )
            await self.feed.stop()
            self.audit_sink.close()


async def run_nq_live_async(
    dry_run: bool = True,
    mnq_only: bool = False,
    moc_variant: str = "open_and_1430",
    capital: float = 50_000.0,
    host: str = "127.0.0.1",
    port: int = 7496,
    profile: str = "dual_core",
    risk_scale: float = 1.0,
) -> None:
    logs_dir = Path("logs")
    log_path = configure_nq_live_logging(logs_dir)
    telemetry.setup_file_logging(level=logging.INFO)
    date_str = datetime.now(_KST).strftime("%Y%m%d")
    audit_path = logs_dir / f"nq_live_audit_{date_str}.jsonl"
    pos_path = logs_dir / "nq_positions_ledger.json"

    cfg = NqQuadConfig.from_profile(
        profile=profile,
        risk_scale=risk_scale,
        initial_capital=capital,
        mnq_only=mnq_only,
        moc_variant=moc_variant,
    )
    audit_sink = JsonlAuditSink(audit_path)
    pos_store = JsonPositionStore(pos_path)

    def _on_watchdog(msg: str) -> None:
        now_et = datetime.now(_ET)
        runner._consecutive_watchdog_alerts += 1
        logger.error("WATCHDOG ALERT (#%d): %s", runner._consecutive_watchdog_alerts, msg)
        audit_sink.emit(
            "NQ_WATCHDOG_ALERT",
            now_et,
            count=runner._consecutive_watchdog_alerts,
            has_active_trade=runner._active_trade is not None,
            message=msg,
            kst_time=now_et.astimezone(_KST).isoformat(),
        )
        if runner._consecutive_watchdog_alerts >= 3 and runner._active_trade is not None:
            logger.critical(
                "CRITICAL: %d consecutive RTH feed watchdog alerts while holding %s — exchange protective STOP remains armed!",
                runner._consecutive_watchdog_alerts,
                runner._active_trade.signal.engine,
            )

    feed = IbkrFuturesFeed(symbol_root="NQ", host=host, port=port, on_watchdog_alert=_on_watchdog)
    broker = KisFuturesLiveBrokerAdapter(initial_capital=capital, dry_run=dry_run)
    runner = NqLiveTradingRunner(feed=feed, broker=broker, config=cfg, audit_sink=audit_sink, position_store=pos_store)

    logger.info(
        "NQ Live Persistence Files -> app_log=%s | audit_jsonl=%s | positions=%s | kis_api=%s",
        log_path,
        audit_path,
        pos_path,
        telemetry.live_api_file,
    )

    def _handle_sig(*_: object) -> None:
        runner._running = False

    for s in (signal.SIGINT, signal.SIGTERM):
        try:
            signal.signal(s, _handle_sig)
        except Exception:
            pass

    try:
        await runner.run(dry_run=dry_run)
    finally:
        telemetry.flush()
