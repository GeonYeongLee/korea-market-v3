"""
Event Handlers for UnifiedTradingRunner (MinutePulse, Tick, BarClose).
Drives intraday/overnight exit dispatch, HTS/screener entries, and idle feed cleanup polymorphically.
"""

from __future__ import annotations

import logging
from dataclasses import replace
from datetime import datetime, time, timedelta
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
        and not runner.strategy.is_entry_capacity_exhausted
        and runner.strategy.max_daily_positions > 0
        and not runner.risk_guard.is_circuit_broken
        and runner.strategy.scanner.start_time <= dt.time() <= runner.strategy.scanner.end_time
    )


def entry_blocked(runner: UnifiedTradingRunner, symbol: str) -> bool:
    """Returns True if new entries for `symbol` are currently blocked."""
    return (
        runner.strategy.is_entry_capacity_exhausted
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


async def resubscribe_active_candidates(runner: UnifiedTradingRunner) -> None:
    """Restores feed subscriptions for qualified candidates that lost theirs.

    Slots being temporarily full must not strand candidates: while full we
    keep existing subscriptions, and once a slot frees (or after a WS
    eviction) any active candidate missing from the feed is resubscribed so
    tick/bar entry evaluation can resume.
    """
    strategy = runner.strategy
    if strategy.is_entry_capacity_exhausted or runner.risk_guard.is_circuit_broken:
        return
    subscribed = set(runner.feed.active_symbols())
    for sym in sorted(strategy._active_candidates - subscribed):
        if (
            sym in strategy._active_positions
            or sym in strategy._pending_buy_symbols
            or strategy.is_locked_out(sym)
            or strategy.scanner.is_disqualified(sym)
        ):
            continue
        await runner.feed.subscribe(sym)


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
            runner.strategy.allow_overnight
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
        and not runner.strategy.is_entry_capacity_exhausted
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

    # Temporarily full slots keep candidate subscriptions alive; a slot that
    # freed since the last pulse gets its waiting candidates resubscribed.
    await resubscribe_active_candidates(runner)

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


def _note_tick_krx_open(runner: UnifiedTradingRunner, tick: TickEvent) -> None:
    """
    Records only a KRX open the tick itself carries (`krx_day_open`).

    Never awaits REST and never records `tick.price` (an UN tick's price is
    the first integrated/NXT trade, not the KRX auction open). NXT symbols
    (no `krx_day_open`) stay unrecorded here and are confirmed by the
    minute-pulse J-quote resolution below.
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
    """Confirms unconfirmed carried opens via `"J"` quotes, once per minute.

    Runs on the minute pulse (guaranteed even for tick-less symbols).
    Single-flight per symbol: the in-flight set + per-minute attempt stamp
    cap fetches at one per symbol per minute regardless of pulse/tick rate.
    Failures are swallowed (logged) so a pulse can never fail on REST.
    """
    if ev.time < runner._market_open_time:
        return
    exit_policy = runner.strategy.exit_policy
    note_open = getattr(exit_policy, "note_regular_open_price", None)
    recorded_open = getattr(exit_policy, "recorded_open_price", None)
    if not callable(note_open) or not callable(recorded_open):
        return
    if not getattr(runner.strategy, "allow_overnight", False):
        return
    get_open = getattr(runner.condition_search, "get_krx_open_price", None)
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
    """Processes a real-time execution tick for exit evaluation or forming-bar entry."""
    runner.clock.sync_time(tick.dt)
    runner.broker.on_tick(tick)
    _note_tick_krx_open(runner, tick)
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
        if sig and not await _submit_exit_signal(runner, sym, pos, sig, tick.price, tick.dt):
            # Tick-path submission failed/blocked: re-open the exit so
            # the next tick/pulse retries instead of stranding the
            # position until the plan path notices (P0-3).
            rb = getattr(runner.strategy.exit_policy, "rollback_live_exit", None)
            if callable(rb):
                rb(sym, at=tick.dt)
            # A REST-rejected exit may still have been accepted by the
            # exchange (APBK0400 at the open vs a later WS fill). Cancel any
            # resting sell so the retry cannot double-sell, then resubmit
            # the residual once if the position is still open.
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
    # Only a traded KRX/J or parquet regular bar may record the confirmed
    # open: UN-origin bars (`kis_ws_un`), the synthetic 15:30 fallback bar,
    # and zero-volume placeholder bars are excluded (P0-1/P0-2).
    note_open = getattr(runner.strategy.exit_policy, "note_regular_open_price", None)
    if (
        callable(note_open)
        and bar.volume > 0
        and bar.source not in ("kis_ws_un", "daily_close_auction_fallback")
    ):
        note_open(sym, bar.dt, bar.open)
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
        if not was_active:
            runner.strategy._candidate_bar_min.setdefault(sym, bar_min)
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
        first_qual_bar = (not was_active) or (runner.strategy._candidate_bar_min.get(sym) == bar_min)
        if entry_sig and runner.strategy.is_same_bar_scan_inverted(
            bar, entry_sig, first_qual_bar=first_qual_bar
        ):
            runner.strategy.entry.rollback_entered_symbol(sym)
            entry_sig = None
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
