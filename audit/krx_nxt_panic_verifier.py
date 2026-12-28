"""
Strategy Contract Verifiers for `krx_open_panic_mr` (`PB1_KRX_0902`) and `nxt_pm_panic_mr` (`FAM_A`).
Audits 8 invariants each: causality/Bar-0, permutation invariance, KRX 7-tier ticks & venue rules,
single-fire/rollback, time exit & hard timeout safety, bull/late-open skip, AST pure-sync Zero-I/O <=300 lines.
"""

from __future__ import annotations

from datetime import date, datetime, time

from audit._common import ContractCheckResult, verify_strategy_modules_ast_dip
from core.krx_ticks import get_krx_tick_size, krx_upper_limit_price
from engine.models import (
    MinuteBar,
    OrderType,
    Position,
    ScreenerCandidate,
    SessionSchedule,
    SymbolFeatures,
)
from strategy.composite import CompositeStrategyV4


def _make_krx_cand(
    sym: str, rank: int, prev_close: float, *, gap_pct: float = -5.0, r5: float = -8.0, nxt: bool = False
) -> ScreenerCandidate:
    d_open = prev_close * (1.0 + gap_pct / 100.0)
    return ScreenerCandidate(
        symbol=sym, as_of=datetime(2026, 3, 5, 9, 2, 0), turnover=1e9, turnover_rank=rank,
        day_open=d_open, day_high=d_open, day_low=d_open, current_price=d_open,
        prev_close=prev_close, change_pct=gap_pct, body_ret=0.0, is_nxt_eligible=nxt,
        metadata={"prev_5d_ret": r5, "is_prev_nxt_active": nxt},
    )


def _make_pm_cand(
    sym: str, rank: int, prev_close: float, *, gap_pct: float = -6.0, pm_to: float = 3e8, nxt: bool = True
) -> ScreenerCandidate:
    d_open = prev_close * (1.0 + gap_pct / 100.0)
    return ScreenerCandidate(
        symbol=sym, as_of=datetime(2026, 3, 5, 8, 2, 0), turnover=pm_to, turnover_rank=rank,
        day_open=d_open, day_high=d_open, day_low=d_open, current_price=d_open,
        prev_close=prev_close, change_pct=gap_pct, body_ret=0.0, is_nxt_eligible=nxt,
        metadata={"pm_turnover": pm_to},
    )


class KrxOpenPanicVerifier:
    """Contract verifier suite for `krx_open_panic_mr` (`09:02 -> 09:10`)."""

    def run_all_checks(self, strategy: CompositeStrategyV4) -> list[ContractCheckResult]:
        d = date(2026, 3, 5)
        dt = datetime(2026, 3, 5, 9, 2, 0)
        bull = SessionSchedule(d, prev_ks_trend=0.005)
        bear = SessionSchedule(d, prev_ks_trend=-0.005)

        # 1. Causality & Bar-0
        strategy.on_day_open(d, session=bull)
        pos = Position("004090", 100, 20_000.0, 20_000.0, 20_000.0, 20_000.0, entry_dt=dt)
        b0 = MinuteBar("004090", dt, 20_000.0, 22_000.0, 19_000.0, 21_500.0, 100)
        c1_ok = (
            strategy.scanner.start_time == time(9, 2)
            and strategy.scanner.end_time == time(9, 2)
            and strategy.exit_policy.evaluate_exit(pos, bar=b0) is None
        )

        # 2. Permutation invariance & KRX-only exclusion
        a = _make_krx_cand("004090", 10, 20_000.0, gap_pct=-5.0, r5=-8.0, nxt=False)
        b = _make_krx_cand("024060", 20, 20_000.0, gap_pct=-8.0, r5=-10.0, nxt=False)
        nxt_bad = _make_krx_cand("005930", 1, 20_000.0, gap_pct=-15.0, r5=-15.0, nxt=True)
        rk_bad = _make_krx_cand("000440", 105, 20_000.0, gap_pct=-12.0, r5=-12.0, nxt=False)
        strategy.on_day_open(d, session=bull)
        r1 = [x.symbol for x in strategy.scanner.select_from_screener([a, nxt_bad, rk_bad, b])]
        strategy.on_day_open(d, session=bull)
        r2 = [x.symbol for x in strategy.scanner.select_from_screener([rk_bad, b, a, nxt_bad])]
        c2_ok = r1 == r2 == ["024060", "004090"]

        # 3. KRX ticks, MARKET/KRX, upper-limit guard
        c3_ok = True
        for px in (2_340.0, 12_340.0, 34_550.0, 123_400.0, 312_500.0):
            strategy.on_day_open(d, session=bull)
            sig = strategy.entry.evaluate_screener_entry(_make_krx_cand("004090", 1, px), dt)
            if not sig or sig.order_type != OrderType.MARKET or sig.exchange != "KRX":
                c3_ok = False
                continue
            if any(p <= 0.0 or round(p) % get_krx_tick_size(p) != 0 for p in (sig.trigger_price, sig.collar_cap_price)):
                c3_ok = False
        ul = _make_krx_cand("999990", 1, 10_000.0)
        ul.current_price = krx_upper_limit_price(10_000.0)
        strategy.on_day_open(d, session=bull)
        c3_ok = c3_ok and (strategy.entry.evaluate_screener_entry(ul, dt) is None)

        # 4. Single-fire & rollback
        strategy.on_day_open(d, session=bull)
        s1 = strategy.entry.evaluate_screener_entry(a, dt)
        s2 = strategy.entry.evaluate_screener_entry(a, dt)
        strategy.entry.rollback_entered_symbol(a.symbol)
        s3 = strategy.entry.evaluate_screener_entry(a, dt)
        c4_ok = (s1 is not None) and (s2 is None) and (s3 is not None)

        # 5. 09:10 exit & hard timeout <= 09:14
        strategy.on_day_open(d, session=bull)
        ht = getattr(strategy.exit_policy, "hard_timeout", None)
        early = strategy.exit_policy.planned_live_exit_actions({"004090": pos}, datetime(2026, 3, 5, 9, 9, 0))
        due = strategy.exit_policy.planned_live_exit_actions({"004090": pos}, datetime(2026, 3, 5, 9, 10, 0))
        c5_ok = bool(ht is not None and ht <= time(9, 14) and not early and len(due) == 1)

        # 6. Bull gate fail-closed
        strategy.on_day_open(d, session=bear)
        bear_sel = strategy.scanner.select_from_screener([a, b])
        strategy.on_day_open(d, session=SessionSchedule(d, prev_ks_trend=None))
        none_sel = strategy.scanner.select_from_screener([a, b])
        c6_ok = (len(bear_sel) == 0) and (len(none_sel) == 0)

        # 7. Late-open 10:00 skip
        strategy.on_day_open(
            date(2026, 11, 19),
            session=SessionSchedule(date(2026, 11, 19), market_open_time=time(10, 0), prev_ks_trend=0.01),
            features={"004090": SymbolFeatures("004090", 0.05, 1e10, 20_000.0, prev_5d_ret=-10.0, is_prev_nxt_active=False)},
        )
        c7_ok = len(strategy.scanner.select_from_screener([a])) == 0

        # 8. AST pure-sync Zero-I/O <=300 lines
        c8 = verify_strategy_modules_ast_dip(
            ("krx_open_panic/scanner.py", "krx_open_panic/entry.py", "open_panic/exit.py"),
            category="DIP / SRP", name="AST Pure-Sync Zero-I/O & <=300 Lines",
            ok_message="All 3 KRX Open-Panic modules pure sync, zero I/O, <=300 lines.",
        )

        return [
            ContractCheckResult("Bar-0 Causality", "09:02 Scan & Bar-0 Guard", c1_ok, "Scan=09:02; Bar 0 exit suppressed." if c1_ok else "Failed Bar-0 guard."),
            ContractCheckResult("Determinism", "Permutation Invariance & KRX-Only", c2_ok, f"Deterministic non-NXT ranking: {r1}" if c2_ok else f"Unexpected: {r1} vs {r2}"),
            ContractCheckResult("Market Rules", "KRX Ticks, MARKET/KRX & UL Guard", c3_ok, "KRX tick & MARKET/KRX rules valid." if c3_ok else "Tick/market violation."),
            ContractCheckResult("Lifecycle", "Single-Fire & Rollback", c4_ok, "Single-fire + rollback verified." if c4_ok else "Single-fire/rollback broken."),
            ContractCheckResult("Session Guard", "09:10 Exit & Hard Timeout <=09:14", c5_ok, f"Hard timeout={ht}." if c5_ok else f"Timeout failed: {ht}"),
            ContractCheckResult("Regime Gate", "Bull-Only Fail-Closed Gate", c6_ok, "Bear/None prev_ks_trend skips cleanly." if c6_ok else "Regime gate leaked."),
            ContractCheckResult("Calendar", "Late-Open (10:00) Safety Skip", c7_ok, "Late-open day skipped cleanly." if c7_ok else "Late-open leaked."),
            c8,
        ]


class NxtPmPanicVerifier:
    """Contract verifier suite for `nxt_pm_panic_mr` (`08:02 -> 08:30`, KRX fallback `08:55`)."""

    def run_all_checks(self, strategy: CompositeStrategyV4) -> list[ContractCheckResult]:
        d = date(2026, 3, 5)
        dt = datetime(2026, 3, 5, 8, 2, 0)
        sched = SessionSchedule(d)

        # 1. Causality & Bar-0
        strategy.on_day_open(d, session=sched)
        pos = Position("005930", 100, 50_000.0, 50_000.0, 50_000.0, 50_000.0, entry_dt=dt)
        b0 = MinuteBar("005930", dt, 50_000.0, 52_000.0, 49_000.0, 51_500.0, 100, is_premarket=True)
        c1_ok = (
            strategy.enable_premarket
            and strategy.scanner.start_time == time(8, 2)
            and strategy.exit_policy.evaluate_exit(pos, bar=b0) is None
        )

        # 2. Permutation invariance & NXT-only filter
        a = _make_pm_cand("005930", 1, 50_000.0, gap_pct=-6.0, pm_to=3e8, nxt=True)
        b = _make_pm_cand("000660", 2, 100_000.0, gap_pct=-9.0, pm_to=4e8, nxt=True)
        krx_bad = _make_pm_cand("004090", 3, 20_000.0, gap_pct=-15.0, pm_to=5e8, nxt=False)
        low_to = _make_pm_cand("035420", 4, 20_000.0, gap_pct=-12.0, pm_to=1e8, nxt=True)
        strategy.on_day_open(d, session=sched)
        r1 = [x.symbol for x in strategy.scanner.select_from_screener([a, krx_bad, low_to, b])]
        strategy.on_day_open(d, session=sched)
        r2 = [x.symbol for x in strategy.scanner.select_from_screener([low_to, b, a, krx_bad])]
        c2_ok = r1 == r2 == ["000660", "005930"]

        # 3. NXT LIMIT enforcement & KRX ticks
        c3_ok = True
        for px in (2_340.0, 12_340.0, 34_550.0, 123_400.0, 312_500.0):
            strategy.on_day_open(d, session=sched)
            sig = strategy.entry.evaluate_screener_entry(_make_pm_cand("005930", 1, px), dt)
            if not sig or sig.order_type != OrderType.LIMIT or sig.exchange != "NXT":
                c3_ok = False
                continue
            if any(p <= 0.0 or round(p) % get_krx_tick_size(p) != 0 for p in (sig.trigger_price, sig.collar_cap_price)):
                c3_ok = False
        ul = _make_pm_cand("005930", 1, 10_000.0)
        ul.current_price = krx_upper_limit_price(10_000.0)
        strategy.on_day_open(d, session=sched)
        c3_ok = c3_ok and (strategy.entry.evaluate_screener_entry(ul, dt) is None)

        # 4. Single-fire & rollback
        strategy.on_day_open(d, session=sched)
        s1 = strategy.entry.evaluate_screener_entry(a, dt)
        s2 = strategy.entry.evaluate_screener_entry(a, dt)
        strategy.entry.rollback_entered_symbol(a.symbol)
        s3 = strategy.entry.evaluate_screener_entry(a, dt)
        c4_ok = (s1 is not None) and (s2 is None) and (s3 is not None)

        # 5. 08:30 NXT LIMIT exit + 08:55 KRX auction fallback
        strategy.on_day_open(d, session=sched)
        early = strategy.exit_policy.planned_live_exit_actions({"005930": pos}, datetime(2026, 3, 5, 8, 29, 0))
        due = strategy.exit_policy.planned_live_exit_actions({"005930": pos}, datetime(2026, 3, 5, 8, 30, 0))
        fb = strategy.exit_policy.planned_live_exit_actions({"005930": pos}, datetime(2026, 3, 5, 8, 55, 0))
        c5_ok = bool(
            not early
            and len(due) == 1 and due[0][0].order_type == OrderType.LIMIT and due[0][0].exchange == "NXT" and due[0][1] is False
            and len(fb) == 1 and fb[0][0].order_type == OrderType.MARKET and fb[0][0].exchange == "KRX" and fb[0][0].is_auction and fb[0][1] is True
        )

        # 6. Tight collar check (<= 0.5% protective collar)
        c6_ok = getattr(strategy.entry, "buy_collar_pct", 1.0) <= 0.005 and getattr(strategy.exit_policy, "sell_collar_pct", 1.0) <= 0.005

        # 7. Late-open 10:00 skip
        strategy.on_day_open(date(2026, 11, 19), session=SessionSchedule(date(2026, 11, 19), market_open_time=time(10, 0)))
        c7_ok = len(strategy.scanner.select_from_screener([a])) == 0

        # 8. AST pure-sync Zero-I/O <=300 lines
        c8 = verify_strategy_modules_ast_dip(
            ("nxt_pm_panic/scanner.py", "nxt_pm_panic/entry.py", "nxt_pm_panic/exit.py"),
            category="DIP / SRP", name="AST Pure-Sync Zero-I/O & <=300 Lines",
            ok_message="All 3 NXT Premarket-Panic modules pure sync, zero I/O, <=300 lines.",
        )

        return [
            ContractCheckResult("Bar-0 Causality", "08:02 PM Scan & Bar-0 Guard", c1_ok, "Premarket enabled; scan=08:02; Bar 0 suppressed." if c1_ok else "Failed Bar-0 guard."),
            ContractCheckResult("Determinism", "Permutation Invariance & NXT-Only", c2_ok, f"Deterministic NXT ranking: {r1}" if c2_ok else f"Unexpected: {r1} vs {r2}"),
            ContractCheckResult("Market Rules", "NXT LIMIT, KRX Ticks & UL Guard", c3_ok, "NXT LIMIT & KRX tick rules valid." if c3_ok else "NXT LIMIT/tick violation."),
            ContractCheckResult("Lifecycle", "Single-Fire & Rollback", c4_ok, "Single-fire + rollback verified." if c4_ok else "Single-fire/rollback broken."),
            ContractCheckResult("Session Guard", "08:30 NXT Exit & 08:55 KRX Fallback", c5_ok, "NXT LIMIT exit at 08:30 + KRX auction fallback at 08:55." if c5_ok else f"Unexpected: due={due}, fb={fb}"),
            ContractCheckResult("Spread Guard", "Protective Premarket Collar <=0.5%", c6_ok, "Tight buy/sell collars protect premarket spreads." if c6_ok else "Collar too wide."),
            ContractCheckResult("Calendar", "Late-Open (10:00) Safety Skip", c7_ok, "Late-open day skipped cleanly." if c7_ok else "Late-open leaked."),
            c8,
        ]
