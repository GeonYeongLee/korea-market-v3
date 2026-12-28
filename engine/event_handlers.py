"""
Event Handlers for UnifiedTradingRunner (MinutePulse, Tick, BarClose).
Drives overnight exit dispatch, screener entries, KRX open resolution, and idle feed cleanup.
"""

from __future__ import annotations

import logging
from dataclasses import replace
from datetime import datetime, time, timedelta
from typing import TYPE_CHECKING

from engine.candidate_gate import run_screener_window
from engine.models import (
    OPEN_BLOCKED_BAR_SOURCES,
    BarCloseEvent,
    ExitSignal,
    MinutePulseEvent,
    OrderStatus,
    Position,
    TickEvent,
    shift_from_0900,
)

if TYPE_CHECKING:
    from engine.runner import UnifiedTradingRunner

logger = logging.getLogger("korea_market.engine.event_handlers")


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
    """Processes 1-minute pulse: stale buy cleanup, scheduled exits, reconciliation, screener."""
    runner.clock.sync_time(ev.dt)
    await runner.executor.cancel_stale_buy_orders(ev.dt)

    if runner.is_live_tick_driven:
        # Resolve authoritative KRX opens first so same-pulse planned exit checks see them immediately.
        await _resolve_krx_opens_for_pulse(runner, ev)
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
                    rb(sig.symbol, is_krx_open=cancel_sells, at=ev.dt)
        open_sync_t = shift_from_0900(time(9, 0, 15), runner._market_open_time)
        if (
            (runner.strategy.allow_overnight or bool(runner.broker.get_pending_orders()))
            and ev.time >= open_sync_t
            and not runner._post_open_reconciled
            and (runner.broker.get_positions() or runner.broker.get_pending_orders())
        ):
            runner._post_open_reconciled = True
            await _sync_and_drain(runner)
        close_dt = datetime.combine(ev.date, runner._market_close_time)
        post_auction_t = (close_dt + timedelta(seconds=5)).time()
        post_cancel_t = (close_dt + timedelta(minutes=1)).time()
        if (
            ev.time >= post_auction_t
            and not runner._post_auction_reconciled
            and (runner.strategy.allow_overnight or runner.broker.get_pending_orders())
        ):
            runner._post_auction_reconciled = True
            await _sync_and_drain(runner)
            if runner.position_store is not None:
                runner.position_store.save(
                    getattr(runner.broker, "inner", runner.broker).get_positions()
                )
        if ev.time >= post_cancel_t and runner.broker.get_pending_orders():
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

    if ev.time > runner.strategy.cutoff_time or (
        runner.strategy.is_daily_trading_completed and not runner.strategy._pending_buy_symbols
    ):
        for sym in list(runner.feed.active_symbols()):
            await unsubscribe_if_idle(runner, sym)


def _note_tick_krx_open(runner: UnifiedTradingRunner, tick: TickEvent) -> None:
    """
    Records only a KRX open the tick itself carries (`krx_day_open`).

    Never awaits REST and never records `tick.price` (an UN tick's price is
    the first integrated/NXT trade, not the KRX auction open).
    """
    exit_policy = runner.strategy.exit_policy
    note_open = getattr(exit_policy, "note_regular_open_price", None)
    if not callable(note_open):
        return
    if tick.time < runner._market_open_time:
        return
    pos = runner.broker.get_position(tick.symbol)
    if pos is None or pos.quantity <= 0:
        return
    if not getattr(runner.strategy, "allow_overnight", False):
        return
    if pos.entry_dt is None or tick.date <= pos.entry_dt.date():
        return
    recorded_open = getattr(exit_policy, "recorded_open_price", None)
    if callable(recorded_open) and recorded_open(tick.symbol) is not None:
        return
    if tick.krx_day_open > 0.0:
        note_open(tick.symbol, tick.dt, tick.krx_day_open)
    elif tick.tr_id == "H0STCNT0" and tick.day_open > 0.0:
        note_open(tick.symbol, tick.dt, tick.day_open)


async def _resolve_krx_opens_for_pulse(runner: UnifiedTradingRunner, ev: MinutePulseEvent) -> None:
    """Confirms unconfirmed carried opens via `"J"` quotes, once per minute."""
    if ev.time < runner._market_open_time:
        return
    exit_policy = runner.strategy.exit_policy
    note_open = getattr(exit_policy, "note_regular_open_price", None)
    recorded_open = getattr(exit_policy, "recorded_open_price", None)
    if not callable(note_open) or not callable(recorded_open):
        return
    if not getattr(runner.strategy, "allow_overnight", False):
        return
    get_open = getattr(runner.screener, "get_krx_open_price", None)
    if not callable(get_open):
        return
    in_flight: set[str] = getattr(runner, "_krx_open_in_flight", None) or set()
    runner._krx_open_in_flight = in_flight  # type: ignore[attr-defined]
    attempts: dict[str, datetime] = getattr(runner, "_krx_open_attempts", None) or {}
    runner._krx_open_attempts = attempts  # type: ignore[attr-defined]
    pulse_min = ev.dt.replace(second=0, microsecond=0)
    for sym, pos in list(runner.broker.get_positions().items()):
        if not pos or pos.quantity <= 0 or pos.entry_dt is None:
            continue
        if ev.date <= pos.entry_dt.date():
            continue
        if recorded_open(sym) is not None:
            continue
        if sym in in_flight or attempts.get(sym) == pulse_min:
            continue
        in_flight.add(sym)
        try:
            krx_open = await get_open(sym, ev.dt)
        except Exception as exc:  # never propagate: pulse must survive REST errors
            attempts[sym] = pulse_min
            logger.warning("get_krx_open_price(%s) failed: %s", sym, exc, exc_info=True)
            continue
        finally:
            in_flight.discard(sym)
        if krx_open is not None and krx_open > 0.0:
            attempts[sym] = pulse_min
            note_open(sym, ev.dt, float(krx_open))
        elif ev.dt.second >= 10 or pulse_min.time() > runner._market_open_time:
            attempts[sym] = pulse_min


async def handle_tick(runner: UnifiedTradingRunner, tick: TickEvent) -> None:
    """Processes a real-time execution tick for carried-position exit evaluation & KRX open capture."""
    runner.clock.sync_time(tick.dt)
    runner.broker.on_tick(tick)
    _note_tick_krx_open(runner, tick)
    is_premarket_tick = tick.time < runner._market_open_time
    if is_premarket_tick and not runner.strategy.enable_premarket:
        return
    await runner.executor.drain_order_events()

    sym = tick.symbol
    pos = runner.broker.get_position(sym)
    if not pos or pos.quantity <= 0 or sym in runner.strategy._pending_sell_symbols:
        return
    sig = runner.strategy.exit_policy.evaluate_exit(pos, tick=tick)
    if sig and not await _submit_exit_signal(runner, sym, pos, sig, tick.price, tick.dt):
        rb = getattr(runner.strategy.exit_policy, "rollback_live_exit", None)
        if callable(rb):
            rb(sym, at=tick.dt)
        await runner.executor.cancel_pending_sells_for_transition(sym)
        await runner.executor.drain_order_events()
        cur = runner.broker.get_position(sym)
        if cur and cur.quantity > 0 and sym not in runner.strategy._pending_sell_symbols:
            sig2 = runner.strategy.exit_policy.evaluate_exit(cur, tick=tick)
            if (
                sig2
                and not await _submit_exit_signal(runner, sym, cur, sig2, tick.price, tick.dt)
                and callable(rb)
            ):
                rb(sym, at=tick.dt)


async def handle_bar_close(runner: UnifiedTradingRunner, ev: BarCloseEvent) -> None:
    """Processes a completed 1-minute bar for KRX open capture and carried-position exits."""
    bar = ev.bar
    runner.clock.sync_time(ev.dt)
    runner.broker.on_bar(bar)
    is_premarket_bar = getattr(bar, "is_premarket", False) or bar.time < runner._market_open_time
    if is_premarket_bar and not runner.strategy.enable_premarket:
        return
    await runner.executor.drain_order_events()

    sym = bar.symbol
    bar_min = bar.dt.replace(second=0, microsecond=0)
    note_open = getattr(runner.strategy.exit_policy, "note_regular_open_price", None)
    if callable(note_open) and bar.volume > 0 and bar.source not in OPEN_BLOCKED_BAR_SOURCES:
        note_open(sym, bar.dt, bar.open)
    pos = runner.broker.get_position(sym)
    if not pos or pos.quantity <= 0:
        return
    entry_min = pos.entry_dt.replace(second=0, microsecond=0) if pos.entry_dt else None
    if entry_min is not None and bar_min <= entry_min:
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
