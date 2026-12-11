"""Event Handlers for SpotTradingRunner (`v4/engines/spot/event_handlers.py`)."""
from __future__ import annotations

import logging
from dataclasses import replace
from datetime import datetime, time, timedelta
from typing import TYPE_CHECKING, Optional

from v4.core.models import (
    BarCloseEvent,
    ExitSignal,
    MinuteBar,
    MinutePulseEvent,
    OrderStatus,
    Position,
    TickEvent,
)
from v4.core.ports import DiscoveryMode
from v4.engines.spot.candidate_gate import process_condition_candidates, run_screener_window
from v4.engines.spot.forming_bar import merge_bar0_ref_bar, update_forming_bar

if TYPE_CHECKING:
    from v4.engines.spot.runner import SpotTradingRunner

logger = logging.getLogger("korea_market.v4.engines.spot.event_handlers")


def add_seconds_to_time(base_t: time, delta_seconds: int) -> time:
    base_dt = datetime(2000, 1, 1, base_t.hour, base_t.minute, base_t.second)
    shifted = base_dt + timedelta(seconds=delta_seconds)
    return shifted.time()


def resolve_condition_seq(market_open_time: time, dt: datetime) -> str:
    open_min = market_open_time.hour * 60 + market_open_time.minute
    return "0" if (dt.hour * 60 + dt.minute) <= open_min + 1 else "1"


def can_poll_conditions(runner: "SpotTradingRunner", dt: datetime) -> bool:
    return (
        runner.strategy.discovery_mode == DiscoveryMode.CONDITION_SEARCH
        and not runner.strategy.is_daily_trading_completed
        and runner.strategy.max_daily_positions > 0
        and not runner.risk_guard.is_circuit_broken
        and runner.strategy.scanner.start_time <= dt.time() <= runner.strategy.scanner.end_time
    )


def entry_blocked(runner: "SpotTradingRunner", symbol: str) -> bool:
    return (
        runner.strategy.is_daily_trading_completed
        or runner.strategy.current_slot_notional <= 0.0
        or symbol in runner.strategy._pending_entry_symbols
        or runner.strategy.is_locked_out(symbol)
        or runner.risk_guard.is_circuit_broken
    )


async def unsubscribe_if_idle(runner: "SpotTradingRunner", symbol: str) -> None:
    root_broker = getattr(runner.broker, "inner", runner.broker)
    pos = root_broker.get_position(symbol)
    has_pending = symbol in runner.strategy._pending_entry_symbols or any(
        o.symbol == symbol for o in root_broker.get_pending_orders()
    )
    if (pos is None or pos.quantity <= 0) and not has_pending and symbol in runner.feed.active_symbols():
        await runner.feed.unsubscribe(symbol)


async def prepare_exit_position(runner: "SpotTradingRunner", sym: str, pos: Position) -> Optional[Position]:
    if sym in runner.strategy._pending_entry_symbols:
        await runner.broker.cancel_pending(sym)
        await runner.executor.drain_order_events()
        return runner.broker.get_position(sym)
    return pos


async def _sync_and_drain(runner: "SpotTradingRunner") -> None:
    try:
        await runner.broker.sync_open_orders()
        await runner.executor.drain_order_events()
    except Exception as exc:
        logger.warning("Reconcile sync_open_orders failed: %s", exc)


async def _submit_exit_signal(
    runner: "SpotTradingRunner", sym: str, pos: Position, sig: ExitSignal,
    fallback_price: Optional[float], dt: datetime, *, cancel_pending_exits: bool = False,
) -> bool:
    if sym in runner.strategy._pending_exit_symbols:
        if not cancel_pending_exits:
            return False
        await runner.executor.cancel_pending_exits_for_transition(sym)
        if sym in runner.strategy._pending_exit_symbols:
            await _sync_and_drain(runner)
    if sym in runner.strategy._pending_exit_symbols:
        return False
    cur = await prepare_exit_position(runner, sym, pos)
    cur = runner.broker.get_position(sym) if cancel_pending_exits else cur
    if not cur or cur.quantity <= 0:
        return True
    exec_p = sig.target_price if (sig.target_price is not None and sig.target_price > 0.0) else fallback_price
    ret = await runner.executor.submit_exit_order(
        sym, cur.quantity, exec_p, sig.reason, dt,
        order_type=sig.order_type, exchange=sig.exchange, is_auction=sig.is_auction, side=sig.side,
    )
    return ret is not None and ret.status != OrderStatus.REJECTED


async def handle_minute_pulse(runner: "SpotTradingRunner", ev: MinutePulseEvent) -> None:
    runner.clock.sync_time(ev.dt)
    await runner.executor.cancel_stale_entry_orders(ev.dt)

    if (
        runner.strategy.discovery_mode == DiscoveryMode.CONDITION_SEARCH
        and runner.strategy._daily_trade_count == 0
        and not runner.broker.get_positions()
        and runner.strategy.scanner.start_time <= ev.time <= runner.strategy.scanner.end_time
    ):
        bal = runner.broker.get_balance()
        runner.strategy.refresh_effective_capital(bal.cash if bal is not None else None)

    if runner.is_live_tick_driven:
        for sig, cancel_exits in runner.strategy.exit_policy.planned_live_exit_actions(runner.broker.get_positions(), ev.dt):
            pos = runner.broker.get_position(sig.symbol)
            if pos and pos.quantity > 0 and not await _submit_exit_signal(
                runner, sig.symbol, pos, sig, sig.target_price, ev.dt, cancel_pending_exits=cancel_exits
            ):
                runner.strategy.exit_policy.rollback_live_exit(sig.symbol, is_krx_open=cancel_exits)

        open_sync_t = add_seconds_to_time(runner._market_open_time, 15)
        if runner.strategy.allow_overnight and ev.time >= open_sync_t and not runner._post_open_reconciled and (runner.broker.get_positions() or runner.broker.get_pending_orders()):
            runner._post_open_reconciled = True
            await _sync_and_drain(runner)

        close_sync_t = add_seconds_to_time(runner._market_close_time, 5)
        close_cancel_t = add_seconds_to_time(runner._market_close_time, 15)
        if ev.time >= close_sync_t and not runner._post_auction_reconciled and (runner.strategy.allow_overnight or runner.broker.get_pending_orders()):
            runner._post_auction_reconciled = True
            await _sync_and_drain(runner)
            if runner.position_store is not None:
                runner.position_store.save(getattr(runner.broker, "inner", runner.broker).get_positions())
        if ev.time >= close_cancel_t and runner.broker.get_pending_orders():
            await runner.broker.cancel_pending()
            await runner.executor.drain_order_events()

    scanner = runner.strategy.scanner
    if runner.strategy.discovery_mode == DiscoveryMode.SCREENER and runner.screener is not None and not runner._screener_ran_today:
        if scanner.start_time <= ev.time <= scanner.end_time and not runner.strategy.is_daily_trading_completed and not runner.risk_guard.is_circuit_broken:
            await run_screener_window(runner, ev)

    hard_timeout = runner.strategy.exit_policy.hard_timeout
    if hard_timeout is not None and ev.time >= hard_timeout:
        for sym, pos in list(runner.broker.get_positions().items()):
            if pos and pos.quantity > 0 and sym not in runner.strategy._pending_exit_symbols:
                await runner.broker.cancel_pending(sym)
                await runner.executor.drain_order_events()
                cur = runner.broker.get_position(sym)
                if cur and cur.quantity > 0:
                    await runner.executor.submit_exit_order(
                        sym, cur.quantity, cur.current_price if cur.current_price > 0.0 else cur.avg_price,
                        "HARD_TIMEOUT_1521", ev.dt,
                    )

    if ev.time > runner.strategy.cutoff_time or (runner.strategy.is_daily_trading_completed and not runner.strategy._pending_entry_symbols):
        for sym in list(runner.feed.active_symbols()):
            await unsubscribe_if_idle(runner, sym)
        return

    if runner.condition_poll_interval_sec is None and can_poll_conditions(runner, ev.dt) and runner.condition_search is not None:
        seq = resolve_condition_seq(runner._market_open_time, ev.dt)
        await process_condition_candidates(
            runner.strategy, runner.condition_search, runner.feed,
            runner._day_features, runner._day_prev_closes, ev.dt, seq, audit_sink=runner.audit_sink,
        )


async def handle_tick(runner: "SpotTradingRunner", tick: TickEvent) -> None:
    runner.clock.sync_time(tick.dt)
    runner.broker.on_tick(tick)
    is_premarket_tick = tick.time < runner._market_open_time
    if is_premarket_tick and not runner.strategy.enable_premarket:
        return
    await runner.executor.drain_order_events()

    sym = tick.symbol
    pos = runner.broker.get_position(sym)
    if pos and pos.quantity > 0:
        if sym not in runner.strategy._pending_exit_symbols:
            sig = runner.strategy.exit_policy.evaluate_exit(pos, tick=tick)
            if sig:
                await _submit_exit_signal(runner, sym, pos, sig, tick.price, tick.dt)
        return

    if is_premarket_tick or runner.strategy.discovery_mode == DiscoveryMode.SCREENER or entry_blocked(runner, sym):
        return

    forming_bar = update_forming_bar(runner.strategy._forming_bars, tick, runner.strategy._mid_minute_promoted)
    if tick.day_open > 0.0:
        runner.strategy.scanner.register_day_open(sym, tick.day_open, regular_day_low=tick.day_low)
    day_open = runner.strategy.scanner.get_day_open(sym) or tick.day_open
    eff_low = min(tick.day_low, tick.price) if tick.day_low > 0.0 else tick.price
    if day_open > 0.0 and eff_low > 0.0 and runner.strategy.scanner.check_live_tick_mae(sym, day_open, eff_low):
        runner.strategy._active_candidates.discard(sym)
        await unsubscribe_if_idle(runner, sym)
        return

    if sym not in runner.strategy._active_candidates and runner.strategy.scanner.start_time <= tick.time <= runner.strategy.scanner.end_time:
        if forming_bar.open > 0.0 and forming_bar.cum_turnover > 0.0:
            cands = runner.strategy.scanner.on_bar(forming_bar.date, forming_bar)
            if cands and sym in cands:
                runner.strategy._active_candidates.add(sym)

    if sym in runner.strategy._active_candidates:
        eval_bar = None if sym in runner.strategy._mid_minute_promoted else forming_bar
        entry_sig = runner.strategy.entry.evaluate_entry(sym, bar=eval_bar, tick=tick, context_state=runner.strategy.build_entry_context(sym))
        if entry_sig:
            await runner.executor.submit_entry_order(sym, forming_bar, entry_sig)


async def handle_bar_close(runner: "SpotTradingRunner", ev: BarCloseEvent) -> None:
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
                runner.strategy.exit_policy.elevate_to_phase2(pos, ref_bar=merge_bar0_ref_bar(bar, fb, pos, bar_min))
            return
        if sym not in runner.strategy._pending_exit_symbols:
            sig = runner.strategy.exit_policy.evaluate_exit(pos, bar=bar)
            if sig:
                is_sl = "SL" in sig.reason or "STOP" in sig.reason
                use_sl_open = not runner.is_live_tick_driven and is_sl and sig.target_price and sig.target_price > 0.0
                fallback = min(bar.open, sig.target_price) if use_sl_open else bar.close
                eff_sig = replace(sig, target_price=fallback) if use_sl_open else sig
                await _submit_exit_signal(runner, sym, pos, eff_sig, fallback, bar.dt)
        return

    if is_premarket_bar or runner.strategy.discovery_mode == DiscoveryMode.SCREENER:
        return
    if runner.is_live_tick_driven:
        runner.strategy.scanner.on_bar(bar.date, bar)
        if runner.strategy.scanner.is_disqualified(sym):
            runner.strategy._active_candidates.discard(sym)
            await unsubscribe_if_idle(runner, sym)
        return
    if bar.time > runner.strategy.cutoff_time or entry_blocked(runner, sym):
        return

    was_active, was_disq = sym in runner.strategy._active_candidates, runner.strategy.scanner.is_disqualified(sym)
    qualified_now = was_active and (runner.strategy._candidate_bar_min.get(sym) == bar_min)
    cands = runner.strategy.scanner.on_bar(bar.date, bar)
    if cands and sym in cands:
        runner.strategy._active_candidates.add(sym)
        qualified_now = True

    allow_opt = runner.execution_mode == "optimistic" and getattr(runner.strategy.scanner, "optimistic_prior_mae", True) and was_active and not was_disq
    if not qualified_now and not allow_opt and runner.strategy.scanner.is_disqualified(sym):
        runner.strategy._active_candidates.discard(sym)
        await unsubscribe_if_idle(runner, sym)
        return

    if sym in runner.strategy._active_candidates:
        entry_sig = runner.strategy.entry.evaluate_entry(sym, bar=bar, context_state=runner.strategy.build_entry_context(sym))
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
