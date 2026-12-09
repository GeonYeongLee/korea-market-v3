"""
Event Handlers for UnifiedTradingRunner (MinutePulse, Tick, BarClose).
Drives intraday/overnight exit dispatch, HTS/screener entries, and idle feed cleanup polymorphically.
"""

from __future__ import annotations

import logging
from dataclasses import replace
from datetime import datetime, time
from typing import TYPE_CHECKING

from v4.candidate_gate import process_condition_candidates, run_screener_window
from v4.forming_bar import update_forming_bar
from v4.models import (
    BarCloseEvent,
    ExitSignal,
    MinuteBar,
    MinutePulseEvent,
    OrderStatus,
    Position,
    TickEvent,
    shift_from_0900,
)

if TYPE_CHECKING:
    from v4.runner import UnifiedTradingRunner

logger = logging.getLogger("korea_market.v4.event_handlers")


def resolve_condition_seq(market_open_time: time, dt: datetime) -> str:
    """Returns HTS condition search sequence ('0' during open..open+1m, else '1')."""
    open_min = market_open_time.hour * 60 + market_open_time.minute
    return "0" if (dt.hour * 60 + dt.minute) <= open_min + 1 else "1"


def can_poll_conditions(runner: UnifiedTradingRunner, dt: datetime) -> bool:
    """Returns True if HTS condition search polling is allowed at `dt`."""
    return (
        runner.screener is None
        and not runner.strategy.is_daily_trading_completed
        and runner.strategy.max_daily_positions > 0
        and not runner.risk_guard.is_circuit_broken
        and runner.strategy.scanner.start_time <= dt.time() <= runner.strategy.scanner.end_time
    )


def entry_blocked(runner: UnifiedTradingRunner, symbol: str) -> bool:
    """Returns True if new entries for `symbol` are currently blocked."""
    return (
        runner.strategy.is_daily_trading_completed
        or runner.strategy.current_slot_notional <= 0.0
        or symbol in runner.strategy._pending_buy_symbols
        or runner.strategy.is_locked_out(symbol)
        or runner.risk_guard.is_circuit_broken
    )


async def unsubscribe_if_idle(runner: UnifiedTradingRunner, symbol: str) -> None:
    """Unsubscribes `symbol` from feed if idle across the shared broker."""
    root_broker = getattr(runner.broker, "inner", runner.broker)
    pos = root_broker.get_position(symbol)
    has_pending = symbol in runner.strategy._pending_buy_symbols or any(
        o.symbol == symbol for o in root_broker.get_pending_orders()
    )
    if (
        (pos is None or pos.quantity <= 0)
        and not has_pending
        and symbol in runner.feed.active_symbols()
    ):
        await runner.feed.unsubscribe(symbol)


async def prepare_exit_position(
    runner: UnifiedTradingRunner, sym: str, pos: Position
) -> Position | None:
    """Cancels any pending buy on `sym` before submitting an exit order."""
    if sym in runner.strategy._pending_buy_symbols:
        await runner.broker.cancel_pending(sym)
        await runner.executor.drain_order_events()
        return runner.broker.get_position(sym)
    return pos


async def _sync_and_drain(runner: UnifiedTradingRunner) -> None:
    try:
        await runner.broker.sync_open_orders()
        await runner.executor.drain_order_events()
    except Exception as exc:
        logger.warning("Reconcile sync_open_orders failed: %s", exc, exc_info=True)


async def _submit_exit_signal(
    runner: UnifiedTradingRunner,
    sym: str,
    pos: Position,
    sig: ExitSignal,
    fallback_price: float | None,
    dt: datetime,
    *,
    cancel_pending_sells: bool = False,
) -> bool:
    if sym in runner.strategy._pending_sell_symbols:
        if not cancel_pending_sells:
            return False
        await runner.executor.cancel_pending_sells_for_transition(sym)
        if sym in runner.strategy._pending_sell_symbols:
            await _sync_and_drain(runner)
    if sym in runner.strategy._pending_sell_symbols:
        return False
    cur = await prepare_exit_position(runner, sym, pos)
    cur = runner.broker.get_position(sym) if cancel_pending_sells else cur
    if not cur or cur.quantity <= 0:
        return True
    exec_p = (
        sig.target_price
        if (sig.target_price is not None and sig.target_price > 0.0)
        else fallback_price
    )
    ret = await runner.executor.submit_exit_order(
        sym,
        cur.quantity,
        exec_p,
        sig.reason,
        dt,
        order_type=sig.order_type,
        exchange=sig.exchange,
        is_auction=sig.is_auction,
    )
    return ret is not None and ret.status != OrderStatus.REJECTED


async def handle_minute_pulse(runner: UnifiedTradingRunner, ev: MinutePulseEvent) -> None:
    """Processes 1-minute pulse: stale buy cleanup, scheduled/timeout exits, screener & HTS polling."""
    runner.clock.sync_time(ev.dt)
    await runner.executor.cancel_stale_buy_orders(ev.dt)
    await runner.executor.fallback_due_limit_exits(runner.clock.now())

    if (
        runner.screener is None
        and runner.strategy._daily_trade_count == 0
        and not runner.broker.get_positions()
        and runner.strategy.scanner.start_time <= ev.time <= runner.strategy.scanner.end_time
    ):
        bal = runner.broker.get_balance()
        # Sizing basis: KIS max-orderable amount when present (bal.sizing_cash),
        # else deposit cash. Backtest/fakes have orderable_cash=None -> cash.
        runner.strategy.refresh_effective_capital(bal.sizing_cash if bal is not None else None)

    if runner.is_live_tick_driven:
        for sig, cancel_sells in runner.strategy.exit_policy.planned_live_exit_actions(
            runner.broker.get_positions(), ev.dt
        ):
            pos = runner.broker.get_position(sig.symbol)
            if (
                pos
                and pos.quantity > 0
                and not await _submit_exit_signal(
                    runner,
                    sig.symbol,
                    pos,
                    sig,
                    sig.target_price,
                    ev.dt,
                    cancel_pending_sells=cancel_sells,
                )
            ):
                rb = getattr(runner.strategy.exit_policy, "rollback_live_exit", None)
                if callable(rb):
                    rb(sig.symbol, is_krx_open=cancel_sells)
        open_sync_t = shift_from_0900(time(9, 0, 15), runner._market_open_time)
        if (
            runner.strategy.allow_overnight
            and ev.time >= open_sync_t
            and not runner._post_open_reconciled
            and (runner.broker.get_positions() or runner.broker.get_pending_orders())
        ):
            runner._post_open_reconciled = True
            await _sync_and_drain(runner)
        if (
            ev.time >= time(15, 30, 5)
            and not runner._post_auction_reconciled
            and (runner.strategy.allow_overnight or runner.broker.get_pending_orders())
        ):
            runner._post_auction_reconciled = True
            await _sync_and_drain(runner)
            if runner.position_store is not None:
                runner.position_store.save(
                    getattr(runner.broker, "inner", runner.broker).get_positions()
                )
        if ev.time >= time(15, 31) and runner.broker.get_pending_orders():
            await runner.broker.cancel_pending()
            await runner.executor.drain_order_events()

    scanner = runner.strategy.scanner
    if (
        runner.screener is not None
        and not runner._screener_ran_today
        and scanner.start_time <= ev.time <= scanner.end_time
        and not runner.strategy.is_daily_trading_completed
        and not runner.risk_guard.is_circuit_broken
    ):
        await run_screener_window(runner, ev)

    hard_timeout = getattr(runner.strategy.exit_policy, "hard_timeout", None)
    if hard_timeout is not None and ev.time >= hard_timeout:
        for sym, pos in list(runner.broker.get_positions().items()):
            if pos and pos.quantity > 0 and sym not in runner.strategy._pending_sell_symbols:
                await runner.broker.cancel_pending(sym)
                await runner.executor.drain_order_events()
                cur = runner.broker.get_position(sym)
                if cur and cur.quantity > 0:
                    await runner.executor.submit_exit_order(
                        sym,
                        cur.quantity,
                        cur.current_price if cur.current_price > 0.0 else cur.avg_price,
                        "HARD_TIMEOUT_1521",
                        ev.dt,
                    )

    if ev.time > runner.strategy.cutoff_time or (
        runner.strategy.is_daily_trading_completed and not runner.strategy._pending_buy_symbols
    ):
        for sym in list(runner.feed.active_symbols()):
            await unsubscribe_if_idle(runner, sym)
        return

    if getattr(runner, "condition_poll_interval_sec", None) is None and can_poll_conditions(
        runner, ev.dt
    ):
        seq = resolve_condition_seq(runner._market_open_time, ev.dt)
        await process_condition_candidates(
            runner.strategy,
            runner.condition_search,
            runner.feed,
            runner._day_features,
            runner._day_prev_closes,
            ev.dt,
            seq,
            audit_sink=runner.audit_sink,
        )


async def handle_tick(runner: UnifiedTradingRunner, tick: TickEvent) -> None:
    """Processes a real-time execution tick for exit evaluation or forming-bar entry."""
    runner.clock.sync_time(tick.dt)
    runner.broker.on_tick(tick)
    is_premarket_tick = tick.time < runner._market_open_time
    if is_premarket_tick and not runner.strategy.enable_premarket:
        return
    await runner.executor.drain_order_events()

    sym = tick.symbol
    pos = runner.broker.get_position(sym)
    if pos and pos.quantity > 0:
        if sym in runner.strategy._pending_sell_symbols:
            await runner.executor.fallback_due_limit_exits(
                runner.clock.now(), symbol=sym, tick_price=tick.price
            )
            return
        sig = runner.strategy.exit_policy.evaluate_exit(pos, tick=tick)
        if sig:
            await _submit_exit_signal(runner, sym, pos, sig, tick.price, tick.dt)
        return

    if is_premarket_tick or runner.screener is not None or entry_blocked(runner, sym):
        return

    forming_bar = update_forming_bar(
        runner.strategy._forming_bars, tick, runner.strategy._mid_minute_promoted
    )
    if tick.day_open > 0.0:
        runner.strategy.scanner.register_day_open(sym, tick.day_open, krx_day_low=tick.day_low)
    day_open = runner.strategy.scanner.get_day_open(sym) or tick.day_open
    eff_low = min(tick.day_low, tick.price) if tick.day_low > 0.0 else tick.price
    if (
        day_open > 0.0
        and eff_low > 0.0
        and runner.strategy.scanner.check_live_tick_mae(sym, day_open, eff_low)
    ):
        runner.strategy._active_candidates.discard(sym)
        await unsubscribe_if_idle(runner, sym)
        return

    if (
        sym not in runner.strategy._active_candidates
        and runner.strategy.scanner.start_time <= tick.time <= runner.strategy.scanner.end_time
        and forming_bar.open > 0.0
        and forming_bar.cum_turnover > 0.0
    ):
        cands = runner.strategy.scanner.on_bar(forming_bar.date, forming_bar)
        if cands and sym in cands:
            runner.strategy._active_candidates.add(sym)

    if sym in runner.strategy._active_candidates:
        eval_bar = None if sym in runner.strategy._mid_minute_promoted else forming_bar
        entry_sig = runner.strategy.entry.evaluate_entry(
            sym, bar=eval_bar, tick=tick, context_state=runner.strategy.build_entry_context(sym)
        )
        if entry_sig:
            await runner.executor.submit_entry_order(sym, forming_bar, entry_sig)


def _merge_bar0_ref_bar(
    bar: MinuteBar, fb: MinuteBar | None, pos: Position, bar_min: datetime
) -> MinuteBar:
    """Preserves true minute open/high/low/volume/turnover from forming_bar or entry ref_bar on Bar 0 close."""
    src_o = src_h = src_l = src_to = 0.0
    src_v = 0
    if fb is not None and fb.dt == bar_min:
        src_o, src_h, src_l, src_v, src_to = fb.open, fb.high, fb.low, fb.volume, fb.turnover
    else:
        rb = pos.metadata.get("ref_bar")
        rb_dt = rb.get("dt") if isinstance(rb, dict) else None
        if isinstance(rb_dt, datetime) and rb_dt.replace(second=0, microsecond=0) == bar_min:
            src_o, src_h, src_l = (
                float(rb.get("open") or 0.0),
                float(rb.get("high") or 0.0),
                float(rb.get("low") or 0.0),
            )
            src_v, src_to = int(rb.get("volume") or 0), float(rb.get("turnover") or 0.0)
    if src_o <= 0.0:
        return bar
    lows = [x for x in (src_l, bar.low) if x > 0.0]
    return MinuteBar(
        symbol=bar.symbol,
        dt=bar.dt,
        open=src_o,
        high=max(src_h, bar.high),
        low=min(lows) if lows else bar.low,
        close=bar.close,
        volume=max(src_v, bar.volume),
        turnover=max(src_to, bar.turnover),
        vwap=bar.vwap,
        cum_turnover=max(fb.cum_turnover, bar.cum_turnover)
        if (fb and fb.dt == bar_min)
        else bar.cum_turnover,
        is_premarket=bar.is_premarket,
        source=bar.source,
    )


async def handle_bar_close(runner: UnifiedTradingRunner, ev: BarCloseEvent) -> None:
    """Processes a completed 1-minute bar: Phase 2 elevation, exits, and backtest entries."""
    bar = ev.bar
    runner.clock.sync_time(ev.dt)
    runner.broker.on_bar(bar)
    is_premarket_bar = getattr(bar, "is_premarket", False) or bar.time < runner._market_open_time
    if is_premarket_bar and not runner.strategy.enable_premarket:
        return
    await runner.executor.drain_order_events()

    sym = bar.symbol
    bar_min = bar.dt.replace(second=0, microsecond=0)
    fb = runner.strategy._forming_bars.get(sym)
    if fb is None or fb.dt <= bar_min:
        runner.strategy._mid_minute_promoted.discard(sym)
    pos = runner.broker.get_position(sym)
    if pos and pos.quantity > 0:
        entry_min = pos.entry_dt.replace(second=0, microsecond=0) if pos.entry_dt else None
        if entry_min is not None and bar_min <= entry_min:
            if bar_min == entry_min:
                if fb is not None and fb.dt <= bar_min:
                    runner.strategy._forming_bars.pop(sym, None)
                runner.strategy.exit_policy.elevate_to_phase2(
                    pos, ref_bar=_merge_bar0_ref_bar(bar, fb, pos, bar_min)
                )
            return
        if sym not in runner.strategy._pending_sell_symbols:
            sig = runner.strategy.exit_policy.evaluate_exit(pos, bar=bar)
            if sig:
                is_sl = "SL" in sig.reason or "STOP" in sig.reason
                use_sl_open = (
                    not runner.is_live_tick_driven
                    and is_sl
                    and sig.target_price
                    and sig.target_price > 0.0
                )
                fallback = min(bar.open, sig.target_price) if use_sl_open else bar.close
                eff_sig = replace(sig, target_price=fallback) if use_sl_open else sig
                await _submit_exit_signal(runner, sym, pos, eff_sig, fallback, bar.dt)
        return

    if is_premarket_bar or runner.screener is not None:
        return
    if runner.is_live_tick_driven:
        runner.strategy.scanner.on_bar(bar.date, bar)
        if runner.strategy.scanner.is_disqualified(sym):
            runner.strategy._active_candidates.discard(sym)
            await unsubscribe_if_idle(runner, sym)
        return
    if bar.time > runner.strategy.cutoff_time or entry_blocked(runner, sym):
        return

    was_active, was_disq = (
        sym in runner.strategy._active_candidates,
        runner.strategy.scanner.is_disqualified(sym),
    )
    qualified_now = was_active and (runner.strategy._candidate_bar_min.get(sym) == bar_min)
    cands = runner.strategy.scanner.on_bar(bar.date, bar)
    if cands and sym in cands:
        runner.strategy._active_candidates.add(sym)
        qualified_now = True

    allow_opt = (
        runner.execution_mode == "optimistic"
        and getattr(runner.strategy.scanner, "optimistic_prior_mae", True)
        and was_active
        and not was_disq
    )
    if not qualified_now and not allow_opt and runner.strategy.scanner.is_disqualified(sym):
        runner.strategy._active_candidates.discard(sym)
        await unsubscribe_if_idle(runner, sym)
        return

    if sym in runner.strategy._active_candidates:
        entry_sig = runner.strategy.entry.evaluate_entry(
            sym, bar=bar, context_state=runner.strategy.build_entry_context(sym)
        )
        if entry_sig:
            filled_pos = await runner.executor.submit_entry_order(sym, bar, entry_sig)
            if filled_pos is not None and filled_pos.quantity > 0:
                p1_sig = runner.strategy.exit_policy.evaluate_exit(filled_pos, bar=bar)
                if p1_sig:
                    await _submit_exit_signal(runner, sym, filled_pos, p1_sig, bar.close, bar.dt)
                rem = runner.broker.get_position(sym)
                if rem is not None and rem.quantity > 0:
                    runner.strategy.exit_policy.elevate_to_phase2(rem, ref_bar=bar)

    if runner.strategy.scanner.is_disqualified(sym):
        runner.strategy._active_candidates.discard(sym)
        await unsubscribe_if_idle(runner, sym)
