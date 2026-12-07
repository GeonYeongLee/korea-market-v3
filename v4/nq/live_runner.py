"""
Live Trading Orchestrator for NQ Quad-Alpha V1 (Pure DIP: `IFuturesFeedPort` + `IFuturesBrokerPort`).
Reuses `CausalFeatureTracker` & `NqQuadAlphaStrategy` for 1:1 parity with the backtester,
plus `JsonPositionStore`, `JsonlAuditSink`, `DailyRiskGuard`, and emergency kill-switch handling.
"""
from __future__ import annotations

import json
import logging
import logging.handlers
import math
import os
import re
import signal
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional, Sequence
from zoneinfo import ZoneInfo

import pandas as pd

from core import telemetry
from v4.audit_sink import JsonlAuditSink, NullAuditSink
from v4.interfaces import IAuditSink, IPositionStore
from v4.models import BarCloseEvent, MinuteBar, OrderRequest, OrderSide, OrderStatus, OrderType
from v4.nq.data_loader import BarFeatureSnapshot, CausalFeatureTracker
from v4.nq.models import (
    FuturesContractSpec,
    NqQuadConfig,
    allocate_futures_contracts,
    cme_nq_spec,
    round_futures_tick,
)
from v4.nq.ports import (
    IFuturesBrokerPort,
    IFuturesFeatureTracker,
    IFuturesFeedPort,
    IFuturesStrategy,
)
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


_MONTH_CODE_MAP = {"H": "03", "M": "06", "U": "09", "Z": "12"}
_SYM_CONTRACT_RE = re.compile(r"^[A-Z0-9]+?([HMUZ])(\d{1,2})$", re.IGNORECASE)


def _symbol_to_contract_month(symbol: str) -> Optional[str]:
    m = _SYM_CONTRACT_RE.match(symbol.strip())
    if not m:
        return None
    m_num = _MONTH_CODE_MAP.get(m.group(1).upper())
    y_str = m.group(2)
    if not m_num:
        return None
    if len(y_str) == 1:
        yr = 2020 + int(y_str)
    else:
        yr = 2000 + int(y_str)
    return f"{yr}{m_num}"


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
    pending_exit_reason: Optional[str] = None
    entry_dt: Optional[datetime] = None
    contract_month: Optional[str] = None


class NqLiveTradingRunner:
    """Broker/feed-agnostic orchestrator driving NQ Quad-Alpha V1 via pure DIP ports."""

    def __init__(
        self,
        feed: IFuturesFeedPort,
        broker: IFuturesBrokerPort,
        config: Optional[NqQuadConfig] = None,
        audit_sink: Optional[IAuditSink] = None,
        position_store: Optional[IPositionStore] = None,
        strategy: Optional[IFuturesStrategy] = None,
        tracker: Optional[IFuturesFeatureTracker] = None,
        contract_spec: Optional[FuturesContractSpec] = None,
    ) -> None:
        self.feed = feed
        self.broker = broker
        self.cfg = config or NqQuadConfig()
        self.contract_spec: FuturesContractSpec = contract_spec or cme_nq_spec()
        self._local_tz = ZoneInfo(self.contract_spec.timezone)
        self.strategy: IFuturesStrategy = strategy if strategy is not None else NqQuadAlphaStrategy(self.cfg)
        self.tracker: IFuturesFeatureTracker = tracker if tracker is not None else CausalFeatureTracker()
        self.risk_guard = DailyRiskGuard(max_daily_loss=self.cfg.daily_loss_limit_usd, max_consecutive_losses=999)
        self.audit_sink: IAuditSink = audit_sink if audit_sink is not None else NullAuditSink()
        self.position_store = position_store

        self.nq_symbol, _ = self.broker.resolve_symbol(self.contract_spec.primary_root)
        self.mnq_symbol = self.broker.resolve_symbol(self.contract_spec.micro_root)[0] if self.contract_spec.micro_root else ""
        self._cur_cme_date: Optional[str] = None
        self._daily_counts: Dict[str, int] = {}
        self._daily_pnl: float = 0.0
        self._bars_since_exit: int = 999
        self._active_trade: Optional[ActiveLiveTrade] = None
        self._external_position_block: bool = False
        self._stop_recheck_needed: bool = False
        self._feed_contract_pinned: bool = False
        self._warmup_bar_dts: List[datetime] = []
        self._consecutive_watchdog_alerts: int = 0
        self._running: bool = False

    def request_stop(self) -> None:
        """Signals both the runner loop and underlying feed to exit cleanly."""
        self._running = False
        self.feed.request_stop()

    def _round_tick(self, price: float, side: str = "BUY", round_mode: Optional[str] = None) -> float:
        return round_futures_tick(price, tick_size=self.contract_spec.tick_size, side=side, round_mode=round_mode)

    def _to_local_kst(self, dt: datetime) -> tuple[datetime, datetime]:
        local_dt = dt.astimezone(self._local_tz) if dt.tzinfo is not None else dt.replace(tzinfo=self._local_tz)
        return local_dt, local_dt.astimezone(_KST)

    def _reconcile_bars_held_from_warmup(self) -> None:
        tr = self._active_trade
        if tr is None or tr.entry_dt is None or not self._warmup_bar_dts:
            return
        entry_ts = pd.Timestamp(tr.entry_dt)
        if entry_ts.tzinfo is None:
            entry_ts = entry_ts.tz_localize(_ET)
        entry_utc = entry_ts.tz_convert("UTC")
        elapsed_bars = 0
        for bdt in self._warmup_bar_dts:
            bt = pd.Timestamp(bdt)
            if bt.tzinfo is None:
                bt = bt.tz_localize(_ET)
            if bt.tz_convert("UTC") > entry_utc:
                elapsed_bars += 1
        if elapsed_bars > tr.bars_held:
            tr.bars_held = elapsed_bars
            logger.info("Adjusted restored bars_held across downtime warmup -> %d bars", tr.bars_held)

    def warmup_from_bars(self, bars: List[MinuteBar]) -> Optional[BarFeatureSnapshot]:
        self._warmup_bar_dts = [b.dt for b in bars]
        last_snap: Optional[BarFeatureSnapshot] = None
        for b in bars:
            last_snap = self.tracker.update(b.dt, b.open, b.high, b.low, b.close, float(b.volume))
        if last_snap is not None:
            if self._cur_cme_date is not None and self._cur_cme_date != last_snap.cme_date:
                self._daily_counts.clear()
                self._daily_pnl = 0.0
                self.risk_guard.on_day_open(datetime.strptime(last_snap.cme_date, "%Y-%m-%d").date())
            self._cur_cme_date = last_snap.cme_date
            self._load_daily_state()
            self._reconcile_bars_held_from_warmup()
            last_et, last_kst = self._to_local_kst(bars[-1].dt)
            atr5 = float(getattr(last_snap, "atr_5d", float("nan")))
            atr14 = float(getattr(last_snap, "atr_14d", float("nan")))
            sma20 = float(getattr(last_snap, "sma20_d", float("nan")))
            logger.info(
                "NQ Warmup complete | bars=%d | cme_date=%s | last_local=%s | last_KST=%s | atr_5d=%.2f | atr_14d=%.2f | sma20_d=%.2f",
                len(bars),
                last_snap.cme_date,
                last_et.strftime("%Y-%m-%d %H:%M %Z"),
                last_kst.strftime("%Y-%m-%d %H:%M KST"),
                atr5,
                atr14,
                sma20,
            )
            self.audit_sink.emit(
                "NQ_WARMUP",
                last_et,
                bars=len(bars),
                cme_date=last_snap.cme_date,
                last_et=last_et.isoformat(),
                last_kst=last_kst.isoformat(),
                atr_5d=round(atr5, 4) if not math.isnan(atr5) else None,
                atr_14d=round(atr14, 4) if not math.isnan(atr14) else None,
                sma20_d=round(sma20, 4) if not math.isnan(sma20) else None,
            )
        else:
            logger.warning("Futures Warmup returned 0 bars; indicators not yet initialized.")
        return last_snap

    def _check_and_apply_rollover(self, cme_date: str, et_dt: datetime) -> bool:
        if self._active_trade is not None or not self.contract_spec.rollover_enabled:
            return False
        cme_d = datetime.strptime(cme_date, "%Y-%m-%d").date()
        new_nq, _ = self.broker.resolve_symbol(self.contract_spec.primary_root, as_of=cme_d)
        new_mnq = self.broker.resolve_symbol(self.contract_spec.micro_root, as_of=cme_d)[0] if self.contract_spec.micro_root else ""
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
            return True
        return False

    def _reset_session_if_needed(self, cme_date: str, event_dt: Optional[datetime] = None) -> tuple[bool, bool]:
        session_rolled = False
        contract_rolled = False
        if self._cur_cme_date != cme_date:
            session_rolled = True
            prev_date = self._cur_cme_date
            self._cur_cme_date = cme_date
            self._daily_counts.clear()
            self._daily_pnl = 0.0
            cme_d = datetime.strptime(cme_date, "%Y-%m-%d").date()
            self.risk_guard.on_day_open(cme_d)
            ts = event_dt or datetime.now(_ET)
            et_dt, kst_dt = _to_et_kst(ts)
            contract_rolled = self._check_and_apply_rollover(cme_date, et_dt)
            if self._active_trade is not None and self._active_trade.signal.allow_overnight:
                self._stop_recheck_needed = True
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
            self._save_daily_state()
        return session_rolled, contract_rolled

    def _daily_state_path(self) -> Optional[Path]:
        if isinstance(self.position_store, JsonPositionStore):
            stem = self.position_store.path.stem
            name = "nq_daily_state.json" if stem == "nq_positions_ledger" else f"{stem}_daily_state.json"
            return self.position_store.path.with_name(name)
        return None

    def _save_daily_state(self) -> None:
        p = self._daily_state_path()
        if p is None or self._cur_cme_date is None:
            return
        try:
            p.parent.mkdir(parents=True, exist_ok=True)
            tmp = p.with_suffix(".json.tmp")
            tmp.write_text(
                json.dumps(
                    {
                        "cme_date": self._cur_cme_date,
                        "daily_counts": dict(self._daily_counts),
                        "daily_pnl": round(self._daily_pnl, 4),
                        "circuit_broken": self.risk_guard.is_circuit_broken,
                    },
                    ensure_ascii=False,
                    indent=2,
                ),
                encoding="utf-8",
            )
            os.replace(tmp, p)
        except Exception as exc:
            logger.warning("Failed saving NQ daily state (%s): %s", p, exc)

    def _load_daily_state(self) -> None:
        p = self._daily_state_path()
        if p is None or not p.exists():
            return
        try:
            raw = json.loads(p.read_text(encoding="utf-8"))
        except Exception as exc:
            logger.warning("Failed loading NQ daily state (%s): %s", p, exc)
            return
        saved_date = str(raw.get("cme_date") or "")
        if not saved_date:
            return
        if self._cur_cme_date is None:
            self._cur_cme_date = saved_date
        if saved_date == self._cur_cme_date:
            self._daily_counts = {str(k): int(v) for k, v in (raw.get("daily_counts") or {}).items()}
            self._daily_pnl = float(raw.get("daily_pnl") or 0.0)
            self.risk_guard.on_day_open(datetime.strptime(saved_date, "%Y-%m-%d").date())
            if self._daily_pnl != 0.0:
                self.risk_guard.on_trade_completed(self._daily_pnl)
            logger.info(
                "NQ Restored Daily State [%s]: counts=%s | daily_pnl=$%+.2f | circuit_broken=%s",
                saved_date, self._daily_counts, self._daily_pnl, self.risk_guard.is_circuit_broken,
            )

    def _record_trade_pnl(self, entry_cme_date: str, net_pnl: float) -> bool:
        """
        Applies realized PnL strictly to the entry `cme_date` (1:1 parity with `backtester.py`).
        Updates current session `_daily_pnl` / `risk_guard` when closing within the entry session.
        """
        if entry_cme_date == self._cur_cme_date:
            self._daily_pnl += net_pnl
            if net_pnl != 0.0:
                self.risk_guard.on_trade_completed(net_pnl)
            self._save_daily_state()
            return True
        return False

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
                "pending_exit_reason": tr.pending_exit_reason,
                "entry_dt": tr.entry_dt.isoformat() if tr.entry_dt is not None else None,
                "contract_month": tr.contract_month or _symbol_to_contract_month(tr.mnq_symbol or tr.nq_symbol),
                "nq_symbol": tr.nq_symbol,
                "mnq_symbol": tr.mnq_symbol,
            }
            for sym in (tr.nq_symbol, tr.mnq_symbol):
                if sym and sym in positions:
                    positions[sym].strategy_id = str(getattr(self.strategy, "name", "nq_quad_alpha_v1"))
                    positions[sym].metadata["nq_trade"] = dict(trade_meta)
        self.position_store.save(positions)
        self._save_daily_state()

    def _reconcile_offline_closed_legs(self, prior_positions: Dict[str, Any], cur_positions: Dict[str, Any]) -> None:
        """
        Records realized PnL into `_daily_pnl` / `risk_guard` for any previously open
        NQ/MNQ trade legs that were closed on CME (e.g., exchange STOP fill) while offline.
        """
        if self.broker.is_simulated or not self.broker.last_reconcile_ok or not prior_positions:
            return
        now_et = datetime.now(_ET)
        fallback_cme_d = (now_et + timedelta(days=1)).date() if now_et.hour >= 18 else now_et.date()
        if self._cur_cme_date is None:
            self._cur_cme_date = fallback_cme_d.strftime("%Y-%m-%d")
            self.risk_guard.on_day_open(fallback_cme_d)

        for key, prior_pos in prior_positions.items():
            sym = (getattr(prior_pos, "symbol", "") or str(key).rsplit(":", 1)[-1]).strip()
            if not sym:
                continue
            meta = prior_pos.metadata.get("nq_trade") if getattr(prior_pos, "metadata", None) else None
            if not isinstance(meta, dict) or prior_pos.quantity <= 0:
                continue
            cur_pos = cur_positions.get(sym)
            rem_qty = cur_pos.quantity if (cur_pos is not None and cur_pos.direction == prior_pos.direction) else 0
            closed_qty = int(prior_pos.quantity) - int(rem_qty)
            if closed_qty <= 0:
                continue
            stop_oid = str((meta.get("stop_order_ids") or {}).get(sym, "") or "")
            fill_info = self.broker.lookup_order_fill(stop_oid) if stop_oid else None
            direction = int(meta.get("direction", prior_pos.direction or 1))
            entry_px = float(meta.get("entry_price") or prior_pos.avg_price or 0.0)
            sl_dist = float(meta.get("sl_dist") or 0.0)
            exit_side_str = "SELL" if direction > 0 else "BUY"
            sl_fallback = self._round_tick(entry_px - sl_dist if direction > 0 else entry_px + sl_dist, exit_side_str)
            exit_px = float(fill_info[0]) if fill_info is not None else sl_fallback
            pv, comm_side = self.broker.contract_spec(sym)
            net_pnl = direction * (exit_px - entry_px) * closed_qty * pv - (2.0 * comm_side * closed_qty)
            entry_cme_date = str(meta.get("entry_cme_date") or "")
            self._record_trade_pnl(entry_cme_date, net_pnl)
            logger.warning(
                "NQ OFFLINE EXCHANGE CLOSE DETECTED [%s] sym=%s closed=%d @ %.2f | net_pnl=$%+.2f | daily_pnl=$%+.2f | circuit_broken=%s",
                meta.get("engine", ""), sym, closed_qty, exit_px, net_pnl, self._daily_pnl, self.risk_guard.is_circuit_broken,
            )
            self.audit_sink.emit(
                "NQ_EXIT_SIGNAL",
                now_et,
                reason="EXCHANGE_STOP_FILLED_OFFLINE",
                engine=str(meta.get("engine", "")),
                symbol=sym,
                closed_qty=closed_qty,
                exit_price=exit_px,
                realized_pnl=round(net_pnl, 2),
                entry_cme_date=entry_cme_date,
                daily_pnl=round(self._daily_pnl, 2),
            )

    def reconcile_startup_state(self) -> None:
        """Restores daily counts/PnL and open active NQ/MNQ positions from broker/ledger after restart."""
        self._load_daily_state()
        prior_positions = self.position_store.load() if self.position_store is not None else {}
        positions = self.broker.reconcile_positions(self.position_store)
        self._reconcile_offline_closed_legs(prior_positions, positions)
        if not positions:
            if not self.broker.is_simulated and not self.broker.last_reconcile_ok:
                self._external_position_block = True
                logger.critical("Remote position query failed and no cached ledger exists — blocking new entries fail-closed!")
            else:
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
        expected_dir = int(meta["direction"])
        if not all(p.direction == expected_dir for p in nq_positions.values()):
            actual_dirs = {s: p.direction for s, p in nq_positions.items()}
            self._external_position_block = True
            self._active_trade = None
            logger.critical(
                "OPPOSITE-DIRECTION POSITIONS DETECTED ON STARTUP: expected=%d actual=%s — blocking new entries!",
                expected_dir, actual_dirs,
            )
            self.audit_sink.emit("NQ_OPPOSITE_POSITION_DETECTED", datetime.now(_ET), expected_dir=expected_dir, actual_dirs=actual_dirs)
            return
        nq_sym = str(meta.get("nq_symbol") or self.nq_symbol)
        mnq_sym = str(meta.get("mnq_symbol") or self.mnq_symbol)
        nq_qty = positions[nq_sym].quantity if nq_sym and nq_sym in positions else 0
        mnq_qty = positions[mnq_sym].quantity if mnq_sym and mnq_sym in positions else 0
        # Handle any fallback primary/micro symbols matching prefixes
        micro_root_up = (self.contract_spec.micro_root or "").upper()
        prim_root_up = self.contract_spec.primary_root.upper()
        for sym, pos in nq_positions.items():
            if sym not in (nq_sym, mnq_sym):
                if micro_root_up and sym.upper().startswith(micro_root_up):
                    mnq_sym, mnq_qty = sym, pos.quantity
                elif sym.upper().startswith(prim_root_up):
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
        restored_entry_dt: Optional[datetime] = sample_pos.entry_dt
        if restored_entry_dt is None and meta.get("entry_dt"):
            try:
                restored_entry_dt = datetime.fromisoformat(str(meta["entry_dt"]))
            except ValueError:
                restored_entry_dt = None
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
            pending_exit_reason=meta.get("pending_exit_reason"),
            entry_dt=restored_entry_dt,
            contract_month=meta.get("contract_month") or _symbol_to_contract_month(mnq_sym or nq_sym),
        )
        self._reconcile_bars_held_from_warmup()
        self._stop_recheck_needed = True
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
        nq_sym = nq_symbol if nq_symbol is not None else self.nq_symbol
        mnq_sym = mnq_symbol if mnq_symbol is not None else self.mnq_symbol
        bal = self.broker.get_balance()
        et_dt, _ = self._to_local_kst(dt)
        strat_id = str(getattr(self.strategy, "name", "nq_quad_alpha_v1"))
        ratio = (
            max(1, int(round(self.contract_spec.primary_multiplier / self.contract_spec.micro_multiplier)))
            if self.contract_spec.micro_multiplier > 0.0
            else 1
        )

        filled_nq = 0
        filled_mnq = 0
        weighted_px = 0.0
        total_w = 0
        net_pnl_sum = 0.0
        requested_legs = 0
        filled_legs = 0
        rejected_legs: List[str] = []

        for is_nq, sym, qty in ((True, nq_sym, nq_qty), (False, mnq_sym, mnq_qty)):
            if qty <= 0 or not sym:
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
                strategy_id=strat_id,
                asset_class=self.contract_spec.asset_class,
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
                w = (ratio if is_nq else 1) * exec_q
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

        avg_px = self._round_tick(weighted_px / total_w, "BUY", round_mode="nearest") if total_w > 0 else self._round_tick(price, side.value)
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

    async def _submit_protective_stops(self, tr: ActiveLiveTrade, sl_price: float, dt: datetime, only_symbols: Optional[set[str]] = None) -> None:
        stop_side = OrderSide.SELL if tr.signal.direction > 0 else OrderSide.BUY
        et_dt, _ = self._to_local_kst(dt)
        strat_id = str(getattr(self.strategy, "name", "nq_quad_alpha_v1"))
        for sym, qty in ((tr.nq_symbol, tr.nq_qty), (tr.mnq_symbol, tr.mnq_qty)):
            if qty <= 0 or not sym or (only_symbols is not None and sym not in only_symbols):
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
                strategy_id=strat_id,
                asset_class=self.contract_spec.asset_class,
                is_entry=False,
                reduce_only=True,
            )
            ev = await self.broker.submit_order(req)
            if ev.status in (OrderStatus.PENDING, OrderStatus.FILLED) and ev.order_id:
                tr.stop_order_ids[sym] = ev.order_id
            else:
                tr.stop_order_ids.pop(sym, None)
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

    async def _rewarm_tracker_after_rollover(self) -> bool:
        """Re-warms CausalFeatureTracker on the newly rolled front-month contract to avoid basis-gap corruption."""
        if not self.feed.supports_rollover_rewarm():
            return False
        try:
            warm_bars = await self.feed.fetch_warmup_bars(duration_str="35 D")
            if not warm_bars:
                logger.warning("Rollover re-warm returned 0 bars; keeping existing CausalFeatureTracker")
                return False
            new_tracker = CausalFeatureTracker()
            for b in warm_bars:
                new_tracker.update(b.dt, b.open, b.high, b.low, b.close, float(b.volume))
            self.tracker = new_tracker
            logger.info("Re-warmed CausalFeatureTracker after CME rollover (%d bars on new contract)", len(warm_bars))
            self.audit_sink.emit(
                "NQ_ROLLOVER_REWARM",
                datetime.now(_ET),
                bars=len(warm_bars),
                nq_symbol=self.nq_symbol,
                mnq_symbol=self.mnq_symbol,
            )
            return True
        except Exception as exc:
            logger.error("Failed to re-warm CausalFeatureTracker after rollover: %s", exc)
            return False

    async def _unpin_feed_contract_if_needed(self, cme_date: Optional[str], et_dt: datetime) -> None:
        if self._feed_contract_pinned:
            self.feed.contract_month = None
            self._feed_contract_pinned = False
            eff_date = cme_date or self._cur_cme_date
            if eff_date:
                self._check_and_apply_rollover(eff_date, et_dt)
                cme_d = datetime.strptime(eff_date, "%Y-%m-%d").date()
                if await self.feed.refresh_contract_if_rolled(as_of=cme_d):
                    await self._rewarm_tracker_after_rollover()

    async def _ensure_protective_stops_armed(self, dt: datetime) -> None:
        """
        Re-arms missing/expired protective STOPs ONLY after verifying via `query_remote_positions()`
        that the underlying position is genuinely still open in the expected direction.
        """
        tr = self._active_trade
        if tr is None:
            self._stop_recheck_needed = False
            return
        await self.broker.sync_open_orders()
        if not self.broker.is_simulated and not self.broker.last_sync_orders_ok:
            self._stop_recheck_needed = True
            logger.warning("Skipping protective STOP check because remote open-order sync failed (will retry next bar)")
            return
        pending_ids = {ev.order_id for ev in self.broker.get_pending_orders()}
        old_stop_ids = dict(tr.stop_order_ids)
        missing: set[str] = set()
        cleared_stale = False
        for sym, qty in ((tr.nq_symbol, tr.nq_qty), (tr.mnq_symbol, tr.mnq_qty)):
            if qty <= 0:
                continue
            oid = tr.stop_order_ids.get(sym, "")
            if not oid or oid not in pending_ids:
                if oid:
                    tr.stop_order_ids.pop(sym, None)
                    cleared_stale = True
                missing.add(sym)
        if cleared_stale:
            self._sync_position_store()
        if not missing:
            self._stop_recheck_needed = False
            return

        # Verify remote open positions before re-arming any STOP (no blind naked STOPs!)
        is_long = tr.signal.direction > 0
        sl_lvl = self._round_tick(tr.entry_price - tr.signal.sl_dist, "SELL") if is_long else self._round_tick(tr.entry_price + tr.signal.sl_dist, "BUY")
        et_dt, kst_dt = self._to_local_kst(dt)
        if not self.broker.is_simulated:
            summary = self.broker.query_remote_positions()
            if not summary.query_ok:
                self._stop_recheck_needed = True
                logger.warning("Remote position check failed during STOP re-arm verification — skipping blind STOP placement (will retry)")
                return
            opp_nq = summary.opposite_qty_for_direction(tr.nq_symbol, tr.signal.direction)
            opp_mnq = summary.opposite_qty_for_direction(tr.mnq_symbol, tr.signal.direction)
            if opp_nq > 0 or opp_mnq > 0:
                opp_map = {s: q for s, q in ((tr.nq_symbol, opp_nq), (tr.mnq_symbol, opp_mnq)) if q > 0}
                logger.critical(
                    "OPPOSITE-DIRECTION REMOTE POSITION DETECTED %s during STOP re-arm check — locking new entries!",
                    opp_map,
                )
                self._external_position_block = True
                self.audit_sink.emit("NQ_OPPOSITE_POSITION_DETECTED", et_dt, reason="REARM_CHECK", opp_qty=opp_map)
                self._active_trade = None
                self._stop_recheck_needed = False
                self._sync_position_store()
                return

            exch_realized = 0.0
            exit_side = OrderSide.SELL if is_long else OrderSide.BUY
            for sym in list(missing):
                tr_q = tr.nq_qty if sym == tr.nq_symbol else tr.mnq_qty
                rem_on_exch = min(tr_q, summary.qty_for_direction(sym, tr.signal.direction))
                closed_q = tr_q - rem_on_exch
                if closed_q > 0:
                    fill_info = self.broker.lookup_order_fill(old_stop_ids.get(sym, ""))
                    exch_px = fill_info[0] if fill_info is not None else sl_lvl
                    if sym in self.broker.get_positions():
                        sync_req = OrderRequest(
                            symbol=sym, side=exit_side, order_type=OrderType.STOP,
                            quantity=closed_q, price=exch_px, tag="REARM_EXCHANGE_STOP",
                            created_at=dt, strategy_id=str(getattr(self.strategy, "name", "nq_quad_alpha_v1")),
                            asset_class=self.contract_spec.asset_class,
                            is_entry=False, reduce_only=True,
                        )
                        ev_sync = self.broker.record_external_fill(f"rearm_exch_{sym}", sync_req, exch_px, dt, fill_qty=closed_q)
                        exch_realized += ev_sync.net_pnl
                    if sym == tr.nq_symbol:
                        tr.nq_qty = rem_on_exch
                    else:
                        tr.mnq_qty = rem_on_exch
                    if rem_on_exch == 0:
                        missing.discard(sym)
            if exch_realized != 0.0:
                self._record_trade_pnl(tr.entry_cme_date, exch_realized)
            if tr.nq_qty == 0 and tr.mnq_qty == 0:
                self.broker.reconcile_positions(self.position_store)
                logger.info(
                    "Detected exchange STOP closure during re-arm check [%s] | realized=$%+.2f",
                    tr.signal.engine, exch_realized,
                )
                self.audit_sink.emit(
                    "NQ_EXIT_SIGNAL",
                    et_dt,
                    reason="EXCHANGE_STOP_ALREADY_FILLED",
                    engine=tr.signal.engine,
                    direction="LONG" if is_long else "SHORT",
                    exit_price=sl_lvl,
                    bars_held=tr.bars_held,
                    realized_pnl=round(exch_realized, 2),
                    entry_cme_date=tr.entry_cme_date,
                    daily_pnl=round(self._daily_pnl, 2),
                    kst_time=kst_dt.isoformat(),
                )
                self._active_trade = None
                self._stop_recheck_needed = False
                self._bars_since_exit = 0
                self._sync_position_store()
                await self._unpin_feed_contract_if_needed(self._cur_cme_date, et_dt)
                return

        if not missing:
            self._stop_recheck_needed = False
            return

        try:
            await self._submit_protective_stops(tr, sl_lvl, dt, only_symbols=missing)
            self._sync_position_store()
            still_missing = [
                sym for sym, qty in ((tr.nq_symbol, tr.nq_qty), (tr.mnq_symbol, tr.mnq_qty))
                if qty > 0 and not tr.stop_order_ids.get(sym)
            ]
            self._stop_recheck_needed = bool(still_missing)
            if not still_missing:
                logger.info("Re-armed protective STOP for %s legs=%s @ %.2f", tr.signal.engine, sorted(missing), sl_lvl)
                self.audit_sink.emit("NQ_OVERNIGHT_STOP_REARMED", et_dt, engine=tr.signal.engine, symbols=sorted(missing), sl_price=sl_lvl)
            else:
                logger.warning("Protective STOP still missing for %s (will retry next bar)", still_missing)
        except Exception as exc:
            self._stop_recheck_needed = True
            logger.critical("Failed to re-arm protective STOP for %s: %s", tr.signal.engine, exc)

    async def _finalize_kill_switch_close(self, tr: ActiveLiveTrade, dt: datetime) -> None:
        """Verifies remaining exposure after kill switch; retains protection if legs stay open."""
        rem_positions = (
            self.broker.reconcile_positions(self.position_store)
            if not self.broker.is_simulated
            else self.broker.get_positions()
        )
        rem_nq = rem_positions.get(tr.nq_symbol)
        rem_mnq = rem_positions.get(tr.mnq_symbol)
        open_nq = rem_nq.quantity if (rem_nq is not None and rem_nq.quantity > 0) else 0
        open_mnq = rem_mnq.quantity if (rem_mnq is not None and rem_mnq.quantity > 0) else 0
        if not self.broker.last_reconcile_ok:
            self._external_position_block = True
        if open_nq > 0 or open_mnq > 0:
            self._external_position_block = True
            tr.nq_qty = open_nq
            tr.mnq_qty = open_mnq
            self._stop_recheck_needed = True
            logger.critical(
                "Kill switch left remaining open legs NQ=%d MNQ=%d — keeping active trade and re-arming protective STOP!",
                open_nq, open_mnq,
            )
            await self._ensure_protective_stops_armed(dt)
        else:
            self._active_trade = None
            self._stop_recheck_needed = False
            self._bars_since_exit = 0
            self._sync_position_store()
            await self._unpin_feed_contract_if_needed(self._cur_cme_date, _to_et_kst(dt)[0])
            return
        self._sync_position_store()

    async def _escalate_kill_switch_close(self, tr: ActiveLiveTrade, reason: str, dt: datetime) -> None:
        """Invokes kill switch, attributes only incremental flatten PnL to `_daily_pnl`, and finalizes trade."""
        pre_ks_pnl = self.broker.realized_pnl
        await self.broker.emergency_kill_switch(reason)
        ks_pnl = self.broker.realized_pnl - pre_ks_pnl
        if ks_pnl != 0.0:
            self._record_trade_pnl(tr.entry_cme_date, ks_pnl)
        await self._finalize_kill_switch_close(tr, dt)

    async def _close_active_trade(self, reason: str, price: float, dt: datetime) -> None:
        tr = self._active_trade
        if tr is None:
            return
        tr.pending_exit_reason = reason
        et_dt, kst_dt = _to_et_kst(dt)

        # 1. Cancel resting protective STOP orders & verify no orphan live STOP remains
        prev_stop_ids = dict(tr.stop_order_ids)
        for sym, oid in list(tr.stop_order_ids.items()):
            leg_qty = tr.nq_qty if sym == tr.nq_symbol else tr.mnq_qty
            ok = False
            try:
                ok = await self.broker.cancel_order(oid, symbol=sym, qty=max(1, leg_qty))
            except Exception as exc:
                logger.warning("Cancel protective stop raised for %s (%s): %s", oid, sym, exc)
            if ok:
                tr.stop_order_ids.pop(sym, None)
            else:
                # Check if order is already filled/expired before refusing exit
                still_open = True
                try:
                    ok_ord, remote_open = self.broker.is_order_still_open(oid)
                    still_open = remote_open if ok_ord else True
                except Exception:
                    still_open = True
                if not still_open:
                    tr.stop_order_ids.pop(sym, None)

        if tr.stop_order_ids:
            tr.exit_fail_count += 1
            self._sync_position_store()
            logger.critical(
                "UNCANCELLED PROTECTIVE STOPS REMAIN %s — aborting conflicting MARKET exit (fail_count=%d)",
                tr.stop_order_ids, tr.exit_fail_count,
            )
            self.audit_sink.emit(
                "NQ_STOP_CANCEL_FAILED",
                et_dt,
                reason=reason,
                engine=tr.signal.engine,
                stop_order_ids=dict(tr.stop_order_ids),
                fail_count=tr.exit_fail_count,
            )
            if tr.exit_fail_count >= 2:
                await self._escalate_kill_switch_close(tr, f"CONSECUTIVE_STOP_CANCEL_FAIL:{reason}", dt)
            return

        # 2. When remote-backed, verify remote unpaid positions so we never double-close & capture exchange stop PnL
        exit_side = OrderSide.SELL if tr.signal.direction > 0 else OrderSide.BUY
        close_nq_qty = tr.nq_qty
        close_mnq_qty = tr.mnq_qty
        exch_realized = 0.0
        if not self.broker.is_simulated:
            summary = self.broker.query_remote_positions()
            if not summary.query_ok:
                tr.exit_fail_count += 1
                self._stop_recheck_needed = True
                self._sync_position_store()
                logger.error(
                    "Remote positions query failed during close [%s] — deferring close to avoid naked reverse (fail=%d)",
                    reason, tr.exit_fail_count,
                )
                self.audit_sink.emit("NQ_EXIT_RETRY_DEFERRED", et_dt, reason=reason, engine=tr.signal.engine, fail_count=tr.exit_fail_count)
                if tr.exit_fail_count >= 2:
                    await self._escalate_kill_switch_close(tr, f"CONSECUTIVE_REMOTE_CHECK_FAIL:{reason}", dt)
                return

            opp_nq = summary.opposite_qty_for_direction(tr.nq_symbol, tr.signal.direction)
            opp_mnq = summary.opposite_qty_for_direction(tr.mnq_symbol, tr.signal.direction)
            if opp_nq > 0 or opp_mnq > 0:
                opp_map = {s: q for s, q in ((tr.nq_symbol, opp_nq), (tr.mnq_symbol, opp_mnq)) if q > 0}
                logger.critical(
                    "OPPOSITE-DIRECTION REMOTE POSITION DETECTED %s during close [%s] — aborting exit to prevent doubling flip!",
                    opp_map, reason,
                )
                self._external_position_block = True
                self.audit_sink.emit("NQ_OPPOSITE_POSITION_DETECTED", et_dt, reason=reason, opp_qty=opp_map)
                self._active_trade = None
                self._stop_recheck_needed = False
                self._sync_position_store()
                return

            for sym, tr_q in ((tr.nq_symbol, tr.nq_qty), (tr.mnq_symbol, tr.mnq_qty)):
                if not sym or tr_q <= 0:
                    continue
                rem_on_exch = min(tr_q, summary.qty_for_direction(sym, tr.signal.direction))
                exch_closed_q = tr_q - rem_on_exch
                if exch_closed_q > 0:
                    sl_fallback = self._round_tick(
                        tr.entry_price - tr.signal.sl_dist if tr.signal.direction > 0 else tr.entry_price + tr.signal.sl_dist,
                        exit_side.value,
                    )
                    fill_info = self.broker.lookup_order_fill(prev_stop_ids.get(sym, ""))
                    exch_px = (
                        fill_info[0]
                        if fill_info is not None
                        else (
                            sl_fallback
                            if (("STOP" in reason or bool(prev_stop_ids.get(sym))) and sl_fallback > 0)
                            else (price if price > 0 else sl_fallback)
                        )
                    )
                    sync_req = OrderRequest(
                        symbol=sym,
                        side=exit_side,
                        order_type=OrderType.STOP,
                        quantity=exch_closed_q,
                        price=exch_px,
                        tag=f"{reason}_EXCHANGE",
                        created_at=dt,
                        strategy_id=str(getattr(self.strategy, "name", "nq_quad_alpha_v1")),
                        asset_class=self.contract_spec.asset_class,
                        is_entry=False,
                        reduce_only=True,
                    )
                    if sym in self.broker.get_positions():
                        ev_sync = self.broker.record_external_fill(f"exch_{sym}_{tr.bars_held}", sync_req, exch_px, dt, fill_qty=exch_closed_q)
                        exch_realized += ev_sync.net_pnl

            close_nq_qty = min(tr.nq_qty, summary.qty_for_direction(tr.nq_symbol, tr.signal.direction))
            close_mnq_qty = min(tr.mnq_qty, summary.qty_for_direction(tr.mnq_symbol, tr.signal.direction))
            if close_nq_qty == 0 and close_mnq_qty == 0:
                self._record_trade_pnl(tr.entry_cme_date, exch_realized)
                self.broker.reconcile_positions(self.position_store)
                logger.info(
                    "NQ EXCHANGE-CLOSED EXIT [%s] engine=%s | exch_realized=$%+.2f | daily_pnl=$%+.2f",
                    reason, tr.signal.engine, exch_realized, self._daily_pnl,
                )
                self._active_trade = None
                self._stop_recheck_needed = False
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
                    realized_pnl=round(exch_realized, 2),
                    entry_cme_date=tr.entry_cme_date,
                    daily_pnl=round(self._daily_pnl, 2),
                    kst_time=kst_dt.isoformat(),
                )
                await self._unpin_feed_contract_if_needed(self._cur_cme_date, et_dt)
                return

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
        total_realized = exch_realized + res.realized_pnl
        if exch_realized != 0.0 or res.any_filled:
            self._record_trade_pnl(tr.entry_cme_date, total_realized)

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
                await self._escalate_kill_switch_close(tr, f"CONSECUTIVE_EXIT_FAILURE:{reason}", dt)
            else:
                self._stop_recheck_needed = True
                await self._ensure_protective_stops_armed(dt)
                self._sync_position_store()
            return

        logger.info(
            "NQ EXIT [%s] engine=%s | dir=%s | px=%.2f | bars_held=%d | realized=$%+.2f | daily_pnl=$%+.2f | ET=%s | KST=%s",
            reason,
            tr.signal.engine,
            "LONG" if tr.signal.direction > 0 else "SHORT",
            res.avg_fill_price if res.any_filled else price,
            tr.bars_held,
            total_realized,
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
            realized_pnl=round(total_realized, 2),
            entry_cme_date=tr.entry_cme_date,
            daily_pnl=round(self._daily_pnl, 2),
            kst_time=kst_dt.isoformat(),
        )
        self._active_trade = None
        self._stop_recheck_needed = False
        self._bars_since_exit = 0
        self._sync_position_store()
        await self._unpin_feed_contract_if_needed(self._cur_cme_date, et_dt)

    async def process_bar(self, bar: MinuteBar) -> None:
        self._consecutive_watchdog_alerts = 0
        is_backfill = (bar.source == "IBKR_BACKFILL")
        self.broker.on_bar(bar)
        snap = self.tracker.update(bar.dt, bar.open, bar.high, bar.low, bar.close, float(bar.volume))
        session_rolled, contract_rolled = self._reset_session_if_needed(snap.cme_date, bar.dt)
        et_dt, kst_dt = self._to_local_kst(bar.dt)
        if not contract_rolled:
            contract_rolled = self._check_and_apply_rollover(snap.cme_date, et_dt)
        if contract_rolled:
            cme_d = datetime.strptime(snap.cme_date, "%Y-%m-%d").date()
            if await self.feed.refresh_contract_if_rolled(as_of=cme_d):
                await self._rewarm_tracker_after_rollover()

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
            backfill=is_backfill,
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
            if is_backfill:
                self._stop_recheck_needed = True
                if tr.bars_held % 5 == 0:
                    self._sync_position_store()
                return
            sig = tr.signal
            is_long = sig.direction > 0

            # Retry any previously failed exit immediately regardless of current bar price
            if tr.pending_exit_reason is not None:
                await self._close_active_trade(tr.pending_exit_reason, bar.close, bar.dt)
                return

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

            sl_lvl = self._round_tick(tr.entry_price - cur_sl_d, "SELL") if is_long else self._round_tick(tr.entry_price + cur_sl_d, "BUY")
            hsl = (bar.low <= sl_lvl) if is_long else (bar.high >= sl_lvl)
            htp = (bar.high >= tr.tp_price) if is_long else (bar.low <= tr.tp_price)

            if hsl:
                await self._close_active_trade("STOP_LOSS", sl_lvl, bar.dt)
                return
            if htp:
                # KIS OTFM3001U (CPLX_ORD_DVSN_CD="0") lacks native OCO, so TP exits via
                # cancel-STOP + MARKET at bar close using honest bar.close reference price.
                await self._close_active_trade("LIMIT_TP", bar.close, bar.dt)
                return
            if tr.bars_held >= sig.max_hold:
                await self._close_active_trade("TIME_CUT", bar.close, bar.dt)
                return

            # Exit right on the boundary bar whose close IS eod_time (e.g. 14:49 close == 14:50:00 open,
            # or 08:24 close == 08:25:00 open for E4_ON) to avoid a 1-minute live lag vs backtest.
            bar_end_et = et_dt + timedelta(minutes=1)
            if self.contract_spec.market_region == "US":
                bar_end_cme_date = (bar_end_et + timedelta(days=1)).strftime("%Y-%m-%d") if bar_end_et.hour >= 18 else bar_end_et.strftime("%Y-%m-%d")
            else:
                bar_end_cme_date = bar_end_et.strftime("%Y-%m-%d")
            bar_end_t = bar_end_et.strftime("%H:%M")
            if not sig.allow_overnight:
                if bar_end_cme_date != tr.entry_cme_date or bar_end_t >= sig.eod_time:
                    await self._close_active_trade("EOD_EXIT", bar.close, bar.dt)
                    return
            else:
                if bar_end_cme_date != tr.entry_cme_date and sig.eod_time <= bar_end_t < "16:00":
                    await self._close_active_trade("ON_PREMACRO_EXIT", bar.close, bar.dt)
                    return

            if self._stop_recheck_needed or any(qty > 0 and not tr.stop_order_ids.get(sym) for sym, qty in ((tr.nq_symbol, tr.nq_qty), (tr.mnq_symbol, tr.mnq_qty))):
                await self._ensure_protective_stops_armed(bar.dt)
            if tr.bars_held % 5 == 0:
                self._sync_position_store()
            return

        # 2. Evaluate New Entry (STRICTLY skip historical backfill bars after reconnects!)
        self._bars_since_exit += 1
        if is_backfill:
            return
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

        alloc = allocate_futures_contracts(
            self.contract_spec,
            sig.risk_usd,
            sig.sl_dist,
            max_equiv=sig.max_mnq_equiv,
            min_equiv=self.cfg.min_mnq_equiv,
            micro_only=self.cfg.mnq_only,
        )
        side = OrderSide.BUY if sig.direction > 0 else OrderSide.SELL
        tick_sz = self.contract_spec.tick_size
        est_ep = self._round_tick(bar.close + (tick_sz if sig.direction > 0 else -tick_sz), side.value)
        est_tp = self._round_tick(est_ep + sig.tp_dist, "SELL") if sig.direction > 0 else self._round_tick(est_ep - sig.tp_dist, "BUY")
        est_sl = self._round_tick(est_ep - sig.sl_dist, "SELL") if sig.direction > 0 else self._round_tick(est_ep + sig.sl_dist, "BUY")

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
        has_unverified = any("FILL_UNVERIFIED" in r for r in res.rejected_legs)
        if has_unverified:
            self._external_position_block = True
            logger.critical("Entry encountered FILL_UNVERIFIED (%s) — fail-closed flatten & locking new entries!", res.rejected_legs)
            self.audit_sink.emit("NQ_FILL_UNVERIFIED_LOCK", et_dt, engine=sig.engine, rejected=res.rejected_legs)
            pre_ks_pnl = self.broker.realized_pnl
            if not self.broker.is_simulated:
                await self.broker.settle_delay(0.5)
            await self.broker.emergency_kill_switch(f"ENTRY_FILL_UNVERIFIED:{sig.engine}")
            ks_pnl = self.broker.realized_pnl - pre_ks_pnl
            if ks_pnl != 0.0:
                self._record_trade_pnl(snap.cme_date, ks_pnl)
            if not self.broker.is_simulated:
                self.broker.reconcile_positions(self.position_store)
            self._active_trade = None
            self._stop_recheck_needed = False
            self._sync_position_store()
            return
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
        tp_lvl = self._round_tick(actual_ep + sig.tp_dist, "SELL") if sig.direction > 0 else self._round_tick(actual_ep - sig.tp_dist, "BUY")
        sl_lvl_init = self._round_tick(actual_ep - sig.sl_dist, "SELL") if sig.direction > 0 else self._round_tick(actual_ep + sig.sl_dist, "BUY")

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
            entry_dt=bar.dt,
            contract_month=_symbol_to_contract_month(self.mnq_symbol or self.nq_symbol),
        )
        # Crash-safe persistence BEFORE submitting exchange stops
        self._sync_position_store()
        try:
            await self._submit_protective_stops(self._active_trade, sl_lvl_init, bar.dt)
        except Exception as exc:
            logger.critical("Protective STOP submission raised exception after entry fill: %s", exc)
            self.audit_sink.emit("NQ_STOP_SUBMIT_FAILED", et_dt, engine=sig.engine, error=repr(exc))
        finally:
            self._stop_recheck_needed = any(
                qty > 0 and not self._active_trade.stop_order_ids.get(s)
                for s, qty in ((self._active_trade.nq_symbol, self._active_trade.nq_qty), (self._active_trade.mnq_symbol, self._active_trade.mnq_qty))
            )
            self._sync_position_store()

    async def run(self, dry_run: Optional[bool] = None) -> None:
        self._running = True
        is_sim = self.broker.is_simulated if dry_run is None else bool(dry_run)
        now_et, now_kst = _to_et_kst(datetime.now(_ET))
        logger.info(
            "NQ Live Runner START | broker=%s | profile=%s | risk_scale=%.2f | simulated=%s | mnq_only=%s | NQ=%s | MNQ=%s | capital=$%.0f | daily_loss_limit=$%.0f | ET=%s | KST=%s",
            self.broker.broker_name,
            self.cfg.profile,
            self.cfg.risk_scale,
            is_sim,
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
            broker=self.broker.broker_name,
            profile=self.cfg.profile,
            risk_scale=self.cfg.risk_scale,
            dry_run=is_sim,
            mnq_only=self.cfg.mnq_only,
            nq_symbol=self.nq_symbol,
            mnq_symbol=self.mnq_symbol,
            initial_capital=self.cfg.initial_capital,
            daily_loss_limit_usd=self.cfg.daily_loss_limit_usd,
            kst_time=now_kst.isoformat(),
        )
        try:
            # 1. Connect broker (if remote) & reconcile persisted/remote positions BEFORE pinning IBKR feed
            await self.broker.start()
            await self.broker.sync_open_orders()
            self.reconcile_startup_state()
            if self._active_trade is not None and self.feed.contract_month is None:
                active_cm = self._active_trade.contract_month or _symbol_to_contract_month(
                    self._active_trade.mnq_symbol or self._active_trade.nq_symbol
                )
                if active_cm:
                    self.feed.contract_month = active_cm
                    self._feed_contract_pinned = True
                    logger.info("Pinned IBKR feed contract_month=%s to match open active trade (%s)", active_cm, self._active_trade.mnq_symbol)

            await self.feed.start()
            warm_bars = await self.feed.fetch_warmup_bars(duration_str="35 D")
            if not warm_bars:
                warm_bars = await self.feed.fetch_warmup_bars(duration_str="35 D")
            snap_warm = self.warmup_from_bars(warm_bars)
            atr5_w = getattr(snap_warm, "atr_5d", None) if snap_warm is not None else None
            sma20_w = getattr(snap_warm, "sma20_d", None) if snap_warm is not None else None
            if (
                not warm_bars
                or snap_warm is None
                or (isinstance(atr5_w, float) and math.isnan(atr5_w))
                or (isinstance(sma20_w, float) and math.isnan(sma20_w))
            ):
                logger.error(
                    "Futures warmup incomplete (bars=%d, atr_5d=%s, sma20_d=%s)",
                    len(warm_bars),
                    atr5_w if atr5_w is not None else "N/A",
                    sma20_w if sma20_w is not None else "N/A",
                )
                self.audit_sink.emit("NQ_WARMUP_INCOMPLETE", datetime.now(self._local_tz), bars=len(warm_bars))
                if not warm_bars and not is_sim:
                    raise RuntimeError("Futures warmup returned 0 bars — aborting live start")
            await self._ensure_protective_stops_armed(datetime.now(self._local_tz))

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
                "NQ Live Runner SHUTDOWN | broker=%s | daily_pnl=$%+.2f | ET=%s | KST=%s",
                self.broker.broker_name,
                self._daily_pnl,
                stop_et.strftime("%Y-%m-%d %H:%M %Z"),
                stop_kst.strftime("%Y-%m-%d %H:%M KST"),
            )
            self.audit_sink.emit(
                "NQ_SHUTDOWN",
                stop_et,
                broker=self.broker.broker_name,
                daily_pnl=round(self._daily_pnl, 2),
                kst_time=stop_kst.isoformat(),
            )
            try:
                await self.feed.stop()
            finally:
                await self.broker.stop()
                self.audit_sink.close()


def build_futures_broker(
    broker_type: str = "mock",
    capital: float = 50_000.0,
    host: str = "127.0.0.1",
    port: int = 7496,
    dry_run: Optional[bool] = None,
) -> IFuturesBrokerPort:
    """Backward-compatible delegator to `v4.nq.factory.build_futures_broker`."""
    from v4.nq.factory import build_futures_broker as _build
    return _build(broker_type=broker_type, capital=capital, host=host, port=port, dry_run=dry_run)


async def run_nq_live_async(
    broker_type: str = "mock",
    dry_run: Optional[bool] = None,
    mnq_only: bool = False,
    moc_variant: str = "open_and_1430",
    capital: float = 50_000.0,
    host: str = "127.0.0.1",
    port: int = 7496,
    profile: str = "dual_core",
    risk_scale: float = 1.0,
) -> None:
    """Backward-compatible delegator to `v4.nq.factory.run_nq_live_async`."""
    from v4.nq.factory import run_nq_live_async as _run
    await _run(
        broker_type=broker_type,
        dry_run=dry_run,
        mnq_only=mnq_only,
        moc_variant=moc_variant,
        capital=capital,
        host=host,
        port=port,
        profile=profile,
        risk_scale=risk_scale,
    )
