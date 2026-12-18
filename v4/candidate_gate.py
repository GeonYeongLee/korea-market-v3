"""
Candidate Qualification & Realtime Subscription Gate for Korea Market v4.
Enforces `curr_bar_surge_ok` Fast-Pass safety, REST bar splice verification,
NXT WS TR routing resolution, and immediate disqualification unsubscription.
"""

from __future__ import annotations

import logging
from collections.abc import Callable
from datetime import datetime
from typing import TYPE_CHECKING

from v4.forming_bar import _seed_forming_or_mid_promoted, update_forming_bar
from v4.interfaces import IAuditSink, IConditionSearchPort, IRealtimeFeedPort
from v4.models import (
    ConditionCandidate,
    IntradaySnapshot,
    MinuteBar,
    MinutePulseEvent,
    SymbolFeatures,
)
from v4.strategy.composite import CompositeStrategyV4

if TYPE_CHECKING:
    from v4.runner import UnifiedTradingRunner

logger = logging.getLogger("korea_market.v4.candidate_gate")

__all__ = [
    "process_condition_candidates",
    "resolve_is_nxt",
    "run_screener_window",
    "update_forming_bar",
]


def resolve_is_nxt(
    symbol: str,
    cand: ConditionCandidate | None,
    snapshot: IntradaySnapshot | None,
    features: dict[str, SymbolFeatures],
) -> bool | None:
    """Resolves NXT eligibility before WS subscription without blind H0UNCNT0 routing."""
    if cand is not None and cand.is_nxt_eligible is not None:
        return cand.is_nxt_eligible
    feat = features.get(symbol)
    if feat is not None and feat.is_nxt_eligible is not None:
        return feat.is_nxt_eligible
    if snapshot is not None:
        return snapshot.is_nxt_eligible
    return None


def _emit_gate(
    audit_sink: IAuditSink | None,
    as_of: datetime,
    symbol: str,
    *,
    seq: str,
    passed: bool,
    reason: str,
    day_open: float,
    krx_day_low: float,
    cum_turnover: float,
    eff_min_to: float,
    is_nxt: bool | None,
    strategy: CompositeStrategyV4 | None = None,
) -> None:
    if audit_sink is None:
        return
    suppressed_count = 0
    if strategy is not None:
        sig = (as_of.replace(second=0, microsecond=0), passed, reason)
        cache = getattr(strategy, "_last_audit_gate_sig", None)
        suppressed = getattr(strategy, "_suppressed_gate_count", None)
        if cache is None:
            cache = {}
            strategy._last_audit_gate_sig = cache
        if suppressed is None:
            suppressed = {}
            strategy._suppressed_gate_count = suppressed
        if not passed and cache.get(symbol) == sig:
            suppressed[symbol] = int(suppressed.get(symbol, 0)) + 1
            return
        suppressed_count = int(suppressed.pop(symbol, 0))
        cache[symbol] = sig
    audit_sink.emit(
        "CANDIDATE_GATE",
        as_of,
        symbol=symbol,
        seq=seq,
        passed=passed,
        reason=reason,
        day_open=round(float(day_open), 2),
        krx_day_low=round(float(krx_day_low), 2),
        cum_turnover=round(float(cum_turnover), 2),
        eff_min_turnover=round(float(eff_min_to), 2),
        is_nxt=is_nxt,
        **({"suppressed_count": suppressed_count} if suppressed_count else {}),
    )


def _is_poll_aborted(
    strategy: CompositeStrategyV4,
    should_abort: Callable[[], bool] | None,
) -> bool:
    return strategy.is_entry_capacity_exhausted or bool(
        should_abort is not None and should_abort()
    )


def _is_symbol_ineligible(
    strategy: CompositeStrategyV4,
    sym: str,
    *,
    feed: IRealtimeFeedPort | None = None,
    ignore_disqualified: bool = False,
) -> bool:
    # An active candidate that lost its feed subscription (e.g. WS eviction)
    # must remain eligible so the gate can resubscribe it; only a subscribed
    # active candidate is a duplicate.
    active_candidate_duplicate = sym in strategy._active_candidates and (
        feed is None or sym in feed.active_symbols()
    )
    return (
        active_candidate_duplicate
        or sym in strategy._active_positions
        or sym in strategy._pending_buy_symbols
        or strategy.is_locked_out(sym)
        or (not ignore_disqualified and strategy.scanner.is_disqualified(sym))
    )


def _update_scanner_ranks(
    strategy: CompositeStrategyV4, candidates: list[ConditionCandidate]
) -> None:
    rank_fn = getattr(strategy.scanner, "update_turnover_ranks", None)
    if callable(rank_fn):
        ranks = {c.symbol: c.turnover_rank for c in candidates if getattr(c, "turnover_rank", 0) > 0}
        if ranks:
            rank_fn(ranks)


def _seed_vcp_scanner_if_supported(
    strategy: CompositeStrategyV4,
    sym: str,
    recent_bars: list[MinuteBar] | None,
    snapshot: IntradaySnapshot | None,
) -> None:
    seed_fn = getattr(strategy.scanner, "seed_symbol_history", None)
    if callable(seed_fn):
        seed_fn(sym, recent_bars or [], snapshot)


def _emit_poll_once(
    audit_sink: IAuditSink | None,
    strategy: CompositeStrategyV4,
    as_of: datetime,
    eval_min: datetime,
    seq: str,
    candidates: list[ConditionCandidate],
) -> None:
    if audit_sink is None:
        return
    poll_sig = (eval_min, seq, tuple(c.symbol for c in candidates))
    if getattr(strategy, "_last_audit_poll_sig", None) != poll_sig:
        strategy._last_audit_poll_sig = poll_sig
        audit_sink.emit("CANDIDATE_POLL", as_of, seq=seq, count=len(candidates), symbols=list(poll_sig[2]))


async def process_condition_candidates(
    strategy: CompositeStrategyV4,
    condition_search: IConditionSearchPort,
    feed: IRealtimeFeedPort,
    features: dict[str, SymbolFeatures],
    prev_closes: dict[str, float],
    as_of: datetime,
    seq: str,
    audit_sink: IAuditSink | None = None,
    should_abort: Callable[[], bool] | None = None,
) -> None:
    """
    Polls HTS condition search (`HHKST03900400`) and enforces:
      - Fast-Pass ONLY when `curr_bar_surge_ok is True` (pre-verified, e.g. backtest)
      - Mandatory `get_recent_minute_bars()` same-bar verification in live mode
        for turnover-eligible candidates (prevents `09:00`-only `seq="0"` leaks)
      - Immediate `subscribe(sym, is_nxt=...)` / `unsubscribe(sym)` management
    """
    candidates = await condition_search.poll_candidates(as_of, seq=seq)
    if not candidates or _is_poll_aborted(strategy, should_abort):
        return
    _update_scanner_ranks(strategy, candidates)

    eval_min = as_of.replace(second=0, microsecond=0)
    _emit_poll_once(audit_sink, strategy, as_of, eval_min, seq, candidates)

    for cand in candidates:
        if _is_poll_aborted(strategy, should_abort):
            return
        sym = cand.symbol
        if _is_symbol_ineligible(strategy, sym, feed=feed):
            continue

        pre_is_nxt = resolve_is_nxt(sym, cand, None, features)
        if sym in strategy._active_candidates:
            # Previously qualified candidate whose subscription was lost
            # (WS eviction / idle cleanup). Restore the subscription without
            # forcing it through same-bar re-qualification, which would fail
            # once its surge minute has passed. Entry evaluation on ticks /
            # bars still applies every trigger, collar and disqualifier.
            if await feed.subscribe(sym, is_nxt=pre_is_nxt):
                day_open = strategy.scanner.get_day_open(sym) or cand.day_open
                if day_open > 0.0:
                    strategy.entry.register_day_open(sym, day_open)
                _emit_gate(
                    audit_sink,
                    as_of,
                    sym,
                    seq=cand.seq or seq,
                    passed=True,
                    reason="RESUBSCRIBED",
                    day_open=day_open,
                    krx_day_low=cand.krx_day_low,
                    cum_turnover=cand.krx_cum_turnover,
                    eff_min_to=strategy.scanner.effective_min_turnover(sym),
                    is_nxt=pre_is_nxt,
                    strategy=strategy,
                )
            continue
        if cand.prev_close <= 0.0 and prev_closes.get(sym, 0.0) > 0.0:
            strategy.scanner.register_day_open(sym, 0.0, prev_close=prev_closes[sym])
        has_prev_close = (
            cand.prev_close > 0.0
            or prev_closes.get(sym, 0.0) > 0.0
            or (strategy.scanner.get_prev_close(sym) or 0.0) > 0.0
        )

        eff_seq = cand.seq or seq
        fast_pass = cand.curr_bar_surge_ok is True
        eff_min_to = strategy.scanner.effective_min_turnover(sym)

        snapshot: IntradaySnapshot | None = None
        recent_bars: list[MinuteBar] | None = None

        need_snapshot = (
            cand.day_open <= 0.0
            or cand.krx_day_low <= 0.0
            or cand.krx_cum_turnover <= 0.0
            or not has_prev_close
            or (cand.krx_cum_turnover < eff_min_to and pre_is_nxt is not False)
            or callable(getattr(strategy.scanner, "seed_symbol_history", None))
        )
        if need_snapshot:
            snapshot = await condition_search.get_intraday_snapshot(sym, as_of)
            if snapshot is not None and snapshot.prev_close > 0.0:
                prev_closes[sym] = snapshot.prev_close
                strategy.scanner.register_day_open(sym, 0.0, prev_close=snapshot.prev_close)
                has_prev_close = True
            if _is_poll_aborted(strategy, should_abort):
                return
            if _is_symbol_ineligible(strategy, sym, feed=feed):
                continue

        is_nxt = resolve_is_nxt(sym, cand, snapshot, features)
        snap_to = snapshot.cum_turnover if snapshot is not None else 0.0
        cum_turnover = max(cand.krx_cum_turnover, snap_to)

        known_day_open = (
            (strategy.scanner.get_day_open(sym) or 0.0)
            or cand.day_open
            or (snapshot.day_open if snapshot is not None else 0.0)
        )
        known_day_low = cand.krx_day_low or (snapshot.day_low if snapshot is not None else 0.0)

        if (not has_prev_close and (snapshot is None or snapshot.prev_close <= 0.0)) or (
            need_snapshot and snapshot is None and (known_day_open <= 0.0 or known_day_low <= 0.0)
        ):
            _emit_gate(
                audit_sink,
                as_of,
                sym,
                seq=eff_seq,
                passed=False,
                reason="SNAPSHOT_UNAVAILABLE",
                day_open=known_day_open,
                krx_day_low=known_day_low,
                cum_turnover=cum_turnover,
                eff_min_to=eff_min_to,
                is_nxt=is_nxt,
                strategy=strategy,
            )
            continue

        turnover_certain_fail = (
            cum_turnover < eff_min_to
            and (is_nxt is False or snapshot is not None)
            and known_day_open > 0.0
            and known_day_low > 0.0
            and strategy.execution_mode != "optimistic"
        )
        if not fast_pass and not turnover_certain_fail:
            hist_limit = int(getattr(strategy.scanner, "seed_history_limit", 30) or 30)
            recent_bars = await condition_search.get_recent_minute_bars(
                sym, as_of, limit=hist_limit
            )
            if _is_poll_aborted(strategy, should_abort):
                return
            if _is_symbol_ineligible(strategy, sym, feed=feed):
                continue

        passed_eval = strategy.scanner.evaluate_candidate(
            cand, snapshot=snapshot, recent_bars=recent_bars
        )
        was_disqualified = strategy.scanner.is_disqualified(sym)
        day_open = strategy.scanner.get_day_open(sym) or known_day_open
        krx_day_low = known_day_low

        if passed_eval:
            if not await feed.subscribe(sym, is_nxt=is_nxt):
                _emit_gate(
                    audit_sink,
                    as_of,
                    sym,
                    seq=eff_seq,
                    passed=False,
                    reason="WS_CAP_FULL",
                    day_open=day_open,
                    krx_day_low=krx_day_low,
                    cum_turnover=cum_turnover,
                    eff_min_to=eff_min_to,
                    is_nxt=is_nxt,
                    strategy=strategy,
                )
                continue
            aborted = _is_poll_aborted(strategy, should_abort)
            if aborted or _is_symbol_ineligible(
                strategy, sym, feed=feed, ignore_disqualified=was_disqualified
            ):
                if (
                    sym not in strategy._active_positions
                    and sym not in strategy._pending_buy_symbols
                    and (aborted or sym not in strategy._active_candidates)
                ):
                    await feed.unsubscribe(sym)
                if aborted:
                    return
                continue
            _emit_gate(
                audit_sink,
                as_of,
                sym,
                seq=eff_seq,
                passed=True,
                reason="PASSED",
                day_open=day_open,
                krx_day_low=krx_day_low,
                cum_turnover=cum_turnover,
                eff_min_to=eff_min_to,
                is_nxt=is_nxt,
                strategy=strategy,
            )
            if day_open > 0.0:
                strategy.entry.register_day_open(sym, day_open)
            strategy._active_candidates.add(sym)
            strategy._candidate_bar_min[sym] = eval_min
            _seed_vcp_scanner_if_supported(strategy, sym, recent_bars, snapshot)
            _seed_forming_or_mid_promoted(strategy, sym, eval_min, cand, snapshot, recent_bars)
        else:
            reason = strategy.scanner.get_reject_reason(sym) or "REJECTED"
            if turnover_certain_fail and reason == "SAME_BAR_MISS":
                reason = "TURNOVER_LOW"
            _emit_gate(
                audit_sink,
                as_of,
                sym,
                seq=eff_seq,
                passed=False,
                reason=reason,
                day_open=day_open,
                krx_day_low=krx_day_low,
                cum_turnover=cum_turnover,
                eff_min_to=eff_min_to,
                is_nxt=is_nxt,
                strategy=strategy,
            )
            if (
                strategy.scanner.is_disqualified(sym)
                and sym in feed.active_symbols()
                and sym not in strategy._active_positions
                and sym not in strategy._pending_buy_symbols
            ):
                await feed.unsubscribe(sym)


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
    """Runs cross-sectional screener scan and submits auction EntrySignals.

    Attempts repeat on every pulse until the window closes (scanner end
    time, e.g. the 15:29 pulse); ``_screener_ran_today`` is fixed only when
    the window closes or when planned entries were submitted. Every failed
    or empty attempt emits a ``SCREENER_EMPTY`` audit event.
    """
    if runner.screener is None:
        raise RuntimeError("run_screener_window requires runner.screener to be configured")
    runner._screener_attempts += 1
    window_closed = _screener_window_closed(runner, ev)
    try:
        raw_candidates = await runner.screener.scan_universe(as_of=ev.dt, max_candidates=30)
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
    runner.strategy.refresh_effective_capital(bal.sizing_cash if bal is not None else None)
    planned = runner.strategy.plan_screener_entries(raw_candidates, ev.dt)
    if not planned:
        runner.audit_sink.emit("SCREENER_EMPTY", ev.dt, count=len(raw_candidates))
        if raw_candidates or window_closed:
            runner._screener_ran_today = True
        return
    runner._screener_ran_today = True
    for cand, sig in planned:
        if runner.strategy.is_entry_capacity_exhausted or runner.risk_guard.is_circuit_broken:
            break
        existing = runner.broker.get_position(cand.symbol)
        if cand.symbol in runner.strategy._pending_buy_symbols or (
            existing and existing.quantity > 0
        ):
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
