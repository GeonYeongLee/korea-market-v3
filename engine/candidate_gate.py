"""
Cross-Sectional Screener Entry Gate for Korea Market v4 (`anchor_overnight`, `day2_gapdown`).
"""

from __future__ import annotations

import logging
from typing import TYPE_CHECKING

from engine.models import MinuteBar, MinutePulseEvent, OrderSide

if TYPE_CHECKING:
    from engine.runner import UnifiedTradingRunner

logger = logging.getLogger("korea_market.engine.candidate_gate")


def _screener_window_closed(runner: UnifiedTradingRunner, ev: MinutePulseEvent) -> bool:
    """True once the screener window is over: at/after the scanner end time.

    Retries are bounded by the window close (15:29 pulse), never by an
    attempt count: a transient failure at 15:20 must not kill the anchor
    entry for the day. ``_screener_ran_today`` is fixed only here (window
    closed) or after a successful non-empty scan that produced planned
    entries (the daily slots are then filled anyway).
    """
    scanner = runner.strategy.scanner
    end_time = getattr(scanner, "end_time", None)
    return end_time is not None and ev.time >= end_time


async def run_screener_window(runner: UnifiedTradingRunner, ev: MinutePulseEvent) -> None:
    """Runs cross-sectional screener scan and submits planned EntrySignals.

    Attempts repeat on every pulse until the window closes (scanner end
    time, e.g. the 15:29 pulse); ``_screener_ran_today`` is fixed only when
    the window closes or when planned entries were submitted. Every failed
    or empty attempt emits a ``SCREENER_EMPTY`` audit event.
    """
    if runner.screener is None:
        raise RuntimeError("run_screener_window requires runner.screener to be configured")
    runner._screener_attempts += 1
    window_closed = _screener_window_closed(runner, ev)
    extra_fn = getattr(runner.strategy.scanner, "requested_extra_symbols", None)
    extra_syms = extra_fn() if callable(extra_fn) else None
    max_cands = max(1, int(getattr(runner.strategy.scanner, "screener_max_candidates", 30) or 30))
    try:
        raw_candidates = await runner.screener.scan_universe(
            as_of=ev.dt, max_candidates=max_cands, extra_symbols=extra_syms
        )
    except Exception as exc:
        logger.warning(
            "scan_universe attempt %d failed at %s: %s",
            runner._screener_attempts,
            ev.dt,
            exc,
            exc_info=True,
        )
        runner.audit_sink.emit("SCREENER_EMPTY", ev.dt, count=0, error=str(exc))
        if window_closed:
            runner._screener_ran_today = True
        return
    if not raw_candidates:
        runner.audit_sink.emit("SCREENER_EMPTY", ev.dt, count=0)
        if window_closed:
            runner._screener_ran_today = True
        return
    bal = runner.broker.get_balance()
    root_broker = getattr(runner.broker, "inner", runner.broker)
    other_invested = sum(
        p.avg_price * p.quantity * p.contract_multiplier
        for p in root_broker.get_positions().values()
        if p and p.quantity > 0 and p.strategy_id and p.strategy_id != runner.strategy.strategy_id
    )
    other_pending_buy = sum(
        float(o.requested_price or 0.0)
        * int(o.unfilled_quantity or o.requested_quantity or 0)
        * runner.strategy.market_rules.contract_multiplier
        for o in root_broker.get_pending_orders()
        if o.side == OrderSide.BUY and o.strategy_id != runner.strategy.strategy_id
    )
    other_committed = other_invested + other_pending_buy
    if other_committed > 0.0 and bal is not None:
        runner.strategy.refresh_effective_capital(bal.sizing_cash + other_committed)
    else:
        runner.strategy.refresh_effective_capital(bal.sizing_cash if bal is not None else None)
    planned = runner.strategy.plan_screener_entries(raw_candidates, ev.dt)
    if not planned:
        runner.audit_sink.emit("SCREENER_EMPTY", ev.dt, count=len(raw_candidates))
        if raw_candidates or window_closed:
            runner._screener_ran_today = True
        return
    runner._screener_ran_today = True
    for cand, sig in planned:
        if runner.strategy.is_daily_trading_completed or runner.risk_guard.is_circuit_broken:
            break
        existing = runner.broker.get_position(cand.symbol)
        root_existing = root_broker.get_position(cand.symbol)
        root_pending_buy_syms = {
            o.symbol for o in root_broker.get_pending_orders() if o.side == OrderSide.BUY
        }
        if (
            cand.symbol in runner.strategy._pending_buy_symbols
            or cand.symbol in root_pending_buy_syms
            or (existing and existing.quantity > 0)
            or (root_existing and root_existing.quantity > 0)
        ):
            runner.strategy.entry.rollback_entered_symbol(cand.symbol)
            continue
        feat = runner._day_features.get(cand.symbol)
        is_nxt = (
            cand.is_nxt_eligible
            if cand.is_nxt_eligible is not None
            else (feat.is_nxt_eligible if feat else None)
        )
        await runner.feed.subscribe(cand.symbol, is_nxt=is_nxt)
        ref_bar = MinuteBar(
            symbol=cand.symbol,
            dt=ev.dt,
            open=cand.day_open,
            high=cand.day_high,
            low=cand.day_low,
            close=cand.current_price,
            volume=1,
            turnover=cand.turnover,
            cum_turnover=cand.turnover,
        )
        await runner.executor.submit_entry_order(cand.symbol, ref_bar, sig)
