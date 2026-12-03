"""
Live Trading Orchestrator for NQ Quad-Alpha V1 (IBKR TWS 1m Feed + KIS Overseas Futures Broker).
Reuses `CausalFeatureTracker` & `NqQuadAlphaStrategy` for 1:1 parity with the backtester,
plus `JsonPositionStore`, `JsonlAuditSink`, `DailyRiskGuard`, and emergency kill-switch handling.
"""
from __future__ import annotations

import logging
import signal
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from typing import Dict, List, Optional

import pandas as pd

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
        self._running: bool = False

    def warmup_from_bars(self, bars: List[MinuteBar]) -> Optional[BarFeatureSnapshot]:
        last_snap: Optional[BarFeatureSnapshot] = None
        for b in bars:
            last_snap = self.tracker.update(b.dt, b.open, b.high, b.low, b.close, float(b.volume))
        if last_snap is not None:
            self._cur_cme_date = last_snap.cme_date
        return last_snap

    def _reset_session_if_needed(self, cme_date: str) -> None:
        if self._cur_cme_date != cme_date:
            self._cur_cme_date = cme_date
            self._daily_counts.clear()
            self._daily_pnl = 0.0
            self.risk_guard.on_day_open(datetime.strptime(cme_date, "%Y-%m-%d").date())

    async def _submit_leg_orders(
        self, side: OrderSide, nq_qty: int, mnq_qty: int, price: float, tag: str, dt: datetime, is_entry: bool, reduce_only: bool
    ) -> float:
        net_pnl_sum = 0.0
        bal = self.broker.get_balance()
        for sym, qty in ((self.nq_symbol, nq_qty), (self.mnq_symbol, mnq_qty)):
            if qty <= 0:
                continue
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
                continue
            ev = await self.broker.submit_order(req)
            if ev.status == OrderStatus.FILLED:
                net_pnl_sum += ev.net_pnl
            self.audit_sink.emit(
                "NQ_ORDER",
                dt,
                symbol=sym,
                side=side.value,
                qty=qty,
                status=ev.status.value,
                filled_price=ev.filled_price,
                net_pnl=ev.net_pnl,
                tag=tag,
            )
        return net_pnl_sum

    async def _close_active_trade(self, reason: str, price: float, dt: datetime) -> None:
        tr = self._active_trade
        if tr is None:
            return
        exit_side = OrderSide.SELL if tr.signal.direction > 0 else OrderSide.BUY
        realized = await self._submit_leg_orders(
            exit_side, tr.nq_qty, tr.mnq_qty, price, reason, dt, is_entry=False, reduce_only=True
        )
        self._daily_pnl += realized
        self.risk_guard.on_trade_completed(realized)
        self._active_trade = None
        self._bars_since_exit = 0
        if self.position_store is not None:
            self.position_store.save(self.broker.get_positions())

    async def process_bar(self, bar: MinuteBar) -> None:
        self.broker.on_bar(bar)
        snap = self.tracker.update(bar.dt, bar.open, bar.high, bar.low, bar.close, float(bar.volume))
        self._reset_session_if_needed(snap.cme_date)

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
            return

        # 2. Evaluate New Entry
        self._bars_since_exit += 1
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
        ep = round_cme_tick(bar.close + (0.25 if sig.direction > 0 else -0.25), side.value)
        tp_lvl = round_cme_tick(ep + sig.tp_dist, "SELL") if sig.direction > 0 else round_cme_tick(ep - sig.tp_dist, "BUY")

        await self._submit_leg_orders(
            side, alloc.nq_contracts, alloc.mnq_contracts, ep, f"ENTRY_{sig.engine}", bar.dt, is_entry=True, reduce_only=False
        )
        self._daily_counts[sig.engine] = self._daily_counts.get(sig.engine, 0) + 1
        self._active_trade = ActiveLiveTrade(
            signal=sig,
            entry_cme_date=snap.cme_date,
            entry_price=ep,
            tp_price=tp_lvl,
            nq_qty=alloc.nq_contracts,
            mnq_qty=alloc.mnq_contracts,
            nq_symbol=self.nq_symbol,
            mnq_symbol=self.mnq_symbol,
        )
        if self.position_store is not None:
            self.position_store.save(self.broker.get_positions())

    async def run(self, dry_run: bool = True) -> None:
        self._running = True
        await self.feed.start()
        warm_bars = await self.feed.fetch_warmup_bars(duration_str="25 D")
        self.warmup_from_bars(warm_bars)
        await self.broker.sync_open_orders()

        try:
            async for ev in self.feed.stream_events():
                if not self._running:
                    break
                if isinstance(ev, BarCloseEvent):
                    await self.process_bar(ev.bar)
        finally:
            self._running = False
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
    cfg = NqQuadConfig.from_profile(
        profile=profile,
        risk_scale=risk_scale,
        initial_capital=capital,
        mnq_only=mnq_only,
        moc_variant=moc_variant,
    )
    feed = IbkrFuturesFeed(symbol_root="NQ", host=host, port=port)
    broker = KisFuturesLiveBrokerAdapter(initial_capital=capital, dry_run=dry_run)
    audit_sink = JsonlAuditSink(Path("logs") / f"nq_live_audit_{datetime.now().strftime('%Y%m%d')}.jsonl")
    pos_store = JsonPositionStore(Path("logs") / "nq_positions_ledger.json")
    runner = NqLiveTradingRunner(feed=feed, broker=broker, config=cfg, audit_sink=audit_sink, position_store=pos_store)

    def _handle_sig(*_: object) -> None:
        runner._running = False

    for s in (signal.SIGINT, signal.SIGTERM):
        try:
            signal.signal(s, _handle_sig)
        except Exception:
            pass

    await runner.run(dry_run=dry_run)
