"""
Candidate Qualification & Realtime Subscription Gate for Korea Market v4.
Enforces `curr_bar_surge_ok` Fast-Pass safety, REST bar splice verification,
NXT WS TR routing resolution, and immediate disqualification unsubscription.
"""
from __future__ import annotations

from datetime import datetime
from typing import Callable, Dict, List, Optional

from v4.forming_bar import _seed_forming_or_mid_promoted, update_forming_bar
from v4.interfaces import IAuditSink, IConditionSearchPort, IRealtimeFeedPort
from v4.models import ConditionCandidate, IntradaySnapshot, MinuteBar, SymbolFeatures
from v4.strategy.composite import CompositeStrategyV4

__all__ = ["process_condition_candidates", "resolve_is_nxt", "update_forming_bar"]


def resolve_is_nxt(
    symbol: str,
    cand: Optional[ConditionCandidate],
    snapshot: Optional[IntradaySnapshot],
    features: Dict[str, SymbolFeatures],
) -> Optional[bool]:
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
    audit_sink: Optional[IAuditSink], as_of: datetime, symbol: str, seq: str,
    passed: bool, reason: str, day_open: float, krx_day_low: float,
    cum_turnover: float, eff_min_to: float, is_nxt: Optional[bool],
) -> None:
    if audit_sink is not None:
        audit_sink.emit(
            "CANDIDATE_GATE", as_of, symbol=symbol, seq=seq, passed=passed, reason=reason,
            day_open=day_open, krx_day_low=krx_day_low, cum_turnover=cum_turnover,
            eff_min_turnover=eff_min_to, is_nxt=is_nxt,
        )


def _is_poll_aborted(
    strategy: CompositeStrategyV4,
    should_abort: Optional[Callable[[], bool]],
) -> bool:
    return strategy.is_daily_trading_completed or bool(should_abort is not None and should_abort())


def _is_symbol_ineligible(
    strategy: CompositeStrategyV4, sym: str, *, ignore_disqualified: bool = False
) -> bool:
    return (
        sym in strategy._active_candidates
        or sym in strategy._active_positions
        or sym in strategy._pending_buy_symbols
        or strategy.is_locked_out(sym)
        or (not ignore_disqualified and strategy.scanner.is_disqualified(sym))
    )


async def process_condition_candidates(
    strategy: CompositeStrategyV4,
    condition_search: IConditionSearchPort,
    feed: IRealtimeFeedPort,
    features: Dict[str, SymbolFeatures],
    prev_closes: Dict[str, float],
    as_of: datetime,
    seq: str,
    audit_sink: Optional[IAuditSink] = None,
    should_abort: Optional[Callable[[], bool]] = None,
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

        pre_is_nxt = resolve_is_nxt(sym, cand, None, features)
        if cand.prev_close <= 0.0 and prev_closes.get(sym, 0.0) > 0.0:
            strategy.scanner.register_day_open(sym, 0.0, prev_close=prev_closes[sym])
        has_prev_close = (
            cand.prev_close > 0.0
            or prev_closes.get(sym, 0.0) > 0.0
            or (strategy.scanner.get_prev_close(sym) or 0.0) > 0.0
        )

        eff_seq = cand.seq or seq
        fast_pass = (cand.curr_bar_surge_ok is True)
        eff_min_to = strategy.scanner.effective_min_turnover(sym)

        snapshot: Optional[IntradaySnapshot] = None
        recent_bars: Optional[List[MinuteBar]] = None

        need_snapshot = (
            cand.day_open <= 0.0
            or cand.krx_day_low <= 0.0
            or cand.krx_cum_turnover <= 0.0
            or not has_prev_close
            or (cand.krx_cum_turnover < eff_min_to and pre_is_nxt is not False)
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

        is_nxt = resolve_is_nxt(sym, cand, snapshot, features)
        snap_to = snapshot.cum_turnover if snapshot is not None else 0.0
        cum_turnover = max(cand.krx_cum_turnover, snap_to)

        known_day_open = (
            (strategy.scanner.get_day_open(sym) or 0.0)
            or cand.day_open
            or (snapshot.day_open if snapshot is not None else 0.0)
        )
        known_day_low = cand.krx_day_low or (snapshot.day_low if snapshot is not None else 0.0)

        if (
            (not has_prev_close and (snapshot is None or snapshot.prev_close <= 0.0))
            or (need_snapshot and snapshot is None and (known_day_open <= 0.0 or known_day_low <= 0.0))
        ):
            _emit_gate(
                audit_sink, as_of, sym, eff_seq, False, "SNAPSHOT_UNAVAILABLE",
                known_day_open,
                known_day_low,
                cum_turnover, eff_min_to, is_nxt,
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
            recent_bars = await condition_search.get_recent_minute_bars(sym, as_of, limit=30)
            if _is_poll_aborted(strategy, should_abort):
                return
            if _is_symbol_ineligible(strategy, sym):
                continue

        passed_eval = strategy.scanner.evaluate_candidate(cand, snapshot=snapshot, recent_bars=recent_bars)
        was_disqualified = strategy.scanner.is_disqualified(sym)
        day_open = strategy.scanner.get_day_open(sym) or known_day_open
        krx_day_low = known_day_low

        if passed_eval:
            if not await feed.subscribe(sym, is_nxt=is_nxt):
                _emit_gate(audit_sink, as_of, sym, eff_seq, False, "WS_CAP_FULL", day_open, krx_day_low, cum_turnover, eff_min_to, is_nxt)
                continue
            aborted = _is_poll_aborted(strategy, should_abort)
            if aborted or _is_symbol_ineligible(strategy, sym, ignore_disqualified=was_disqualified):
                if (
                    sym not in strategy._active_positions
                    and sym not in strategy._pending_buy_symbols
                    and (aborted or sym not in strategy._active_candidates)
                ):
                    await feed.unsubscribe(sym)
                if aborted:
                    return
                continue
            _emit_gate(audit_sink, as_of, sym, eff_seq, True, "PASSED", day_open, krx_day_low, cum_turnover, eff_min_to, is_nxt)
            if day_open > 0.0:
                strategy.entry.register_day_open(sym, day_open)
            strategy._active_candidates.add(sym)
            strategy._candidate_bar_min[sym] = eval_min
            _seed_forming_or_mid_promoted(strategy, sym, eval_min, cand, snapshot, recent_bars)
        else:
            reason = strategy.scanner.get_reject_reason(sym) or "REJECTED"
            if turnover_certain_fail and reason == "SAME_BAR_MISS":
                reason = "TURNOVER_LOW"
            _emit_gate(audit_sink, as_of, sym, eff_seq, False, reason, day_open, krx_day_low, cum_turnover, eff_min_to, is_nxt)
            if (
                strategy.scanner.is_disqualified(sym)
                and sym in feed.active_symbols()
                and sym not in strategy._active_positions
                and sym not in strategy._pending_buy_symbols
            ):
                await feed.unsubscribe(sym)
