"""Vendor-Neutral Candidate Qualification & Realtime Subscription Gate (`v4/engines/spot/candidate_gate.py`)."""
from __future__ import annotations

import logging
from datetime import datetime
from typing import TYPE_CHECKING, Any, Callable, Dict, List, Optional

from v4.core.models import (
    ConditionCandidate,
    IntradaySnapshot,
    MinuteBar,
    MinutePulseEvent,
    SymbolFeatures,
)
from v4.core.ports import IAuditSink, IConditionSearchPort, IRealtimeFeedPort
from v4.engines.spot.composite import CompositeSpotStrategy
from v4.engines.spot.forming_bar import seed_forming_or_mid_promoted

if TYPE_CHECKING:
    from v4.engines.spot.runner import SpotTradingRunner

logger = logging.getLogger("korea_market.v4.engines.spot.candidate_gate")


def resolve_venue_hint(
    symbol: str,
    cand: Optional[ConditionCandidate],
    snapshot: Optional[IntradaySnapshot],
    features: Dict[str, SymbolFeatures],
) -> Optional[Dict[str, Any]]:
    """Extracts vendor-neutral venue_metadata hint for feed subscription routing."""
    hint: Dict[str, Any] = {}
    feat = features.get(symbol)
    if feat is not None and feat.venue_metadata:
        hint.update(feat.venue_metadata)
    if snapshot is not None and snapshot.venue_metadata:
        hint.update(snapshot.venue_metadata)
    if cand is not None and cand.venue_metadata:
        hint.update(cand.venue_metadata)
    return hint or None


def _emit_gate(
    audit_sink: Optional[IAuditSink], as_of: datetime, symbol: str, seq: str,
    passed: bool, reason: str, day_open: float, regular_day_low: float,
    cum_turnover: float, eff_min_to: float, venue_hint: Optional[Dict[str, Any]],
) -> None:
    if audit_sink is not None:
        audit_sink.emit(
            "CANDIDATE_GATE", as_of, symbol=symbol, seq=seq, passed=passed, reason=reason,
            day_open=day_open, regular_day_low=regular_day_low, cum_turnover=cum_turnover,
            eff_min_turnover=eff_min_to,
            is_nxt=venue_hint.get("is_nxt_eligible") if venue_hint else None,
        )


def _is_poll_aborted(strategy: CompositeSpotStrategy, should_abort: Optional[Callable[[], bool]]) -> bool:
    return strategy.is_daily_trading_completed or bool(should_abort is not None and should_abort())


def _is_symbol_ineligible(
    strategy: CompositeSpotStrategy, sym: str, *, ignore_disqualified: bool = False
) -> bool:
    return (
        sym in strategy._active_candidates
        or sym in strategy._active_positions
        or sym in strategy._pending_entry_symbols
        or strategy.is_locked_out(sym)
        or (not ignore_disqualified and strategy.scanner.is_disqualified(sym))
    )


async def process_condition_candidates(
    strategy: CompositeSpotStrategy,
    condition_search: IConditionSearchPort,
    feed: IRealtimeFeedPort,
    features: Dict[str, SymbolFeatures],
    prev_closes: Dict[str, float],
    as_of: datetime,
    seq: str,
    audit_sink: Optional[IAuditSink] = None,
    should_abort: Optional[Callable[[], bool]] = None,
) -> None:
    candidates = await condition_search.poll_candidates(as_of, seq=seq)
    if not candidates or _is_poll_aborted(strategy, should_abort):
        return

    eval_min = as_of.replace(second=0, microsecond=0)
    if audit_sink is not None:
        poll_sig = (eval_min, seq, tuple(c.symbol for c in candidates))
        if getattr(strategy, "_last_audit_poll_sig", None) != poll_sig:
            setattr(strategy, "_last_audit_poll_sig", poll_sig)
            audit_sink.emit("CANDIDATE_POLL", as_of, seq=seq, count=len(candidates), symbols=list(poll_sig[2]))

    for cand in candidates:
        if _is_poll_aborted(strategy, should_abort):
            return
        sym = cand.symbol
        if _is_symbol_ineligible(strategy, sym):
            continue

        pre_hint = resolve_venue_hint(sym, cand, None, features)
        pre_nxt = pre_hint.get("is_nxt_eligible") if pre_hint else None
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
        snapshot: Optional[IntradaySnapshot] = None
        recent_bars: Optional[List[MinuteBar]] = None

        need_snapshot = (
            cand.day_open <= 0.0
            or cand.regular_day_low <= 0.0
            or cand.regular_cum_turnover <= 0.0
            or not has_prev_close
            or (cand.regular_cum_turnover < eff_min_to and pre_nxt is not False)
        )
        if need_snapshot:
            snapshot = await condition_search.get_intraday_snapshot(sym, as_of)
            if snapshot is not None and snapshot.prev_close > 0.0:
                prev_closes[sym] = snapshot.prev_close
                strategy.scanner.register_day_open(sym, 0.0, prev_close=snapshot.prev_close)
                has_prev_close = True
            if _is_poll_aborted(strategy, should_abort):
                return
            if _is_symbol_ineligible(strategy, sym):
                continue

        venue_hint = resolve_venue_hint(sym, cand, snapshot, features)
        is_nxt = venue_hint.get("is_nxt_eligible") if venue_hint else None
        snap_to = snapshot.cum_turnover if snapshot is not None else 0.0
        cum_turnover = max(cand.regular_cum_turnover, snap_to)
        known_day_open = (
            (strategy.scanner.get_day_open(sym) or 0.0)
            or cand.day_open
            or (snapshot.day_open if snapshot is not None else 0.0)
        )
        known_day_low = cand.regular_day_low or (snapshot.day_low if snapshot is not None else 0.0)

        if (
            (not has_prev_close and (snapshot is None or snapshot.prev_close <= 0.0))
            or (need_snapshot and snapshot is None and (known_day_open <= 0.0 or known_day_low <= 0.0))
        ):
            _emit_gate(audit_sink, as_of, sym, eff_seq, False, "SNAPSHOT_UNAVAILABLE", known_day_open, known_day_low, cum_turnover, eff_min_to, venue_hint)
            continue

        turnover_certain_fail = (
            cum_turnover < eff_min_to
            and (is_nxt is False or snapshot is not None)
            and known_day_open > 0.0
            and known_day_low > 0.0
            and strategy.execution_mode != "optimistic"
        )
        if not fast_pass and not turnover_certain_fail:
            recent_bars = await condition_search.get_recent_minute_bars(sym, as_of, limit=30)
            if _is_poll_aborted(strategy, should_abort):
                return
            if _is_symbol_ineligible(strategy, sym):
                continue

        passed_eval = strategy.scanner.evaluate_candidate(cand, snapshot=snapshot, recent_bars=recent_bars)
        was_disq = strategy.scanner.is_disqualified(sym)
        day_open = strategy.scanner.get_day_open(sym) or known_day_open

        if passed_eval:
            if not await feed.subscribe(sym, venue_hint=venue_hint):
                _emit_gate(audit_sink, as_of, sym, eff_seq, False, "WS_CAP_FULL", day_open, known_day_low, cum_turnover, eff_min_to, venue_hint)
                continue
            aborted = _is_poll_aborted(strategy, should_abort)
            if aborted or _is_symbol_ineligible(strategy, sym, ignore_disqualified=was_disq):
                if (
                    sym not in strategy._active_positions
                    and sym not in strategy._pending_entry_symbols
                    and (aborted or sym not in strategy._active_candidates)
                ):
                    await feed.unsubscribe(sym)
                if aborted:
                    return
                continue
            _emit_gate(audit_sink, as_of, sym, eff_seq, True, "PASSED", day_open, known_day_low, cum_turnover, eff_min_to, venue_hint)
            if day_open > 0.0:
                strategy.entry.register_day_open(sym, day_open)
            strategy._active_candidates.add(sym)
            strategy._candidate_bar_min[sym] = eval_min
            seed_forming_or_mid_promoted(strategy, sym, eval_min, cand, snapshot, recent_bars)
        else:
            reason = strategy.scanner.get_reject_reason(sym) or "REJECTED"
            if turnover_certain_fail and reason == "SAME_BAR_MISS":
                reason = "TURNOVER_LOW"
            _emit_gate(audit_sink, as_of, sym, eff_seq, False, reason, day_open, known_day_low, cum_turnover, eff_min_to, venue_hint)
            if (
                strategy.scanner.is_disqualified(sym)
                and sym in feed.active_symbols()
                and sym not in strategy._active_positions
                and sym not in strategy._pending_entry_symbols
            ):
                await feed.unsubscribe(sym)


async def run_screener_window(runner: "SpotTradingRunner", ev: MinutePulseEvent) -> None:
    assert runner.screener is not None
    runner._screener_attempts += 1
    try:
        raw_candidates = await runner.screener.scan_universe(as_of=ev.dt, max_candidates=30)
    except Exception as exc:
        logger.warning("scan_universe attempt %d failed at %s: %s", runner._screener_attempts, ev.dt, exc)
        if runner._screener_attempts >= 3:
            runner._screener_ran_today = True
        return
    if not raw_candidates:
        if runner._screener_attempts >= 3:
            runner._screener_ran_today = True
            runner.audit_sink.emit("SCREENER_EMPTY", ev.dt, count=0)
        return
    runner._screener_ran_today = True
    bal = runner.broker.get_balance()
    runner.strategy.refresh_effective_capital(bal.cash if bal is not None else None)
    planned = runner.strategy.plan_screener_entries(raw_candidates, ev.dt)
    if not planned:
        runner.audit_sink.emit("SCREENER_EMPTY", ev.dt, count=len(raw_candidates))
        return
    for cand, sig in planned:
        if runner.strategy.is_daily_trading_completed or runner.risk_guard.is_circuit_broken:
            break
        existing = runner.broker.get_position(cand.symbol)
        if cand.symbol in runner.strategy._pending_entry_symbols or (existing and existing.quantity > 0):
            continue
        venue_hint = resolve_venue_hint(cand.symbol, None, None, runner._day_features)
        if cand.venue_metadata:
            venue_hint = {**(venue_hint or {}), **cand.venue_metadata}
        await runner.feed.subscribe(cand.symbol, venue_hint=venue_hint)
        ref_bar = MinuteBar(
            symbol=cand.symbol, dt=ev.dt, open=cand.day_open, high=cand.day_high, low=cand.day_low,
            close=cand.current_price, volume=1, turnover=cand.turnover, cum_turnover=cand.turnover,
        )
        await runner.executor.submit_entry_order(cand.symbol, ref_bar, sig)
