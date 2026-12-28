"""
Intraday Strategy Contract Verifier for Korea Market v4 (`day2_gapdown`).
Audits 8 invariants: Bar-0 SL-only causality, permutation invariance, KRX 7-tier tick
& upper-limit guard, single-fire/rollback, Bar-1+ Dual-Bounds (LHC/HLC), hard timeout
<= 15:19, late-open skip safety, and AST pure-sync Zero-I/O DIP <= 300 lines.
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
    TickEvent,
)
from strategy.composite import CompositeStrategyV4


def _make_day2_cand(
    sym: str,
    rank: int,
    prev_close: float,
    *,
    gap_pct: float = -3.0,
    chg_pct: float = 0.0,
    d1_chg: float = 29.5,
    d1_to: float = 80_000_000_000.0,
) -> ScreenerCandidate:
    d_open = prev_close * (1.0 + gap_pct / 100.0)
    cp = prev_close * (1.0 + chg_pct / 100.0)
    return ScreenerCandidate(
        symbol=sym,
        as_of=datetime(2026, 3, 5, 9, 15, 0),
        turnover=10_000_000_000.0 / max(1, rank),
        turnover_rank=rank,
        day_open=d_open,
        day_high=max(d_open, cp) * 1.01,
        day_low=min(d_open, cp) * 0.99,
        current_price=cp,
        prev_close=prev_close,
        change_pct=chg_pct,
        body_ret=(cp / d_open - 1.0) * 100.0,
        metadata={"prev_day_change_pct": d1_chg, "prev_day_turnover": d1_to},
    )


def _bull_context() -> list[ScreenerCandidate]:
    return [
        _make_day2_cand(f"000{i:02d}0", i, 10_000.0, gap_pct=1.0, chg_pct=1.5, d1_chg=2.0, d1_to=10e9)
        for i in range(1, 7)
    ]


class IntradayStrategyVerifier:
    """Contract verifier suite for active intraday strategies (`allow_overnight=False`)."""

    def run_all_checks(self, strategy: CompositeStrategyV4) -> list[ContractCheckResult]:
        return [
            self.verify_bar0_sl_only_causality(strategy),
            self.verify_permutation_invariance(strategy),
            self.verify_krx_ticks_and_upper_limit(strategy),
            self.verify_single_fire_and_rollback(strategy),
            self.verify_dual_bounds_bar1(strategy),
            self.verify_hard_timeout_before_1520(strategy),
            self.verify_late_open_skip_safety(strategy),
            self.verify_ast_dip_and_line_cap(strategy),
        ]

    def verify_bar0_sl_only_causality(self, strategy: CompositeStrategyV4) -> ContractCheckResult:
        d = date(2026, 3, 5)
        strategy.on_day_open(d)
        pos = Position(
            symbol="004090", quantity=100, avg_price=20_000.0, current_price=20_000.0,
            high_water_mark=20_000.0, low_water_mark=20_000.0,
            entry_dt=datetime(2026, 3, 5, 9, 15, 0),
        )
        strategy.exit_policy.on_position_opened(pos)
        tp_tick = TickEvent(symbol="004090", dt=datetime(2026, 3, 5, 9, 15, 30), price=25_000.0, volume=10)
        sl_tick = TickEvent(symbol="004090", dt=datetime(2026, 3, 5, 9, 15, 45), price=pos.stop_loss_price, volume=10)
        tp_bar = MinuteBar(symbol="004090", dt=datetime(2026, 3, 5, 9, 15, 0), open=20_000.0, high=25_000.0, low=19_900.0, close=24_000.0, volume=100)
        no_tp_tk = strategy.exit_policy.evaluate_exit(pos, tick=tp_tick)
        no_tp_bar = strategy.exit_policy.evaluate_exit(pos, bar=tp_bar)
        sl_sig = strategy.exit_policy.evaluate_exit(pos, tick=sl_tick)
        ok = (no_tp_tk is None) and (no_tp_bar is None) and (sl_sig is not None) and (sl_sig.order_type == OrderType.MARKET)
        return ContractCheckResult(
            "Bar-0 Causality", "Bar-0 Emergency SL Only (No TP)", ok,
            "Bar 0 suppresses TP on both ticks & bars while preserving SL." if ok else "Bar 0 leaked TP or missed SL.",
        )

    def verify_permutation_invariance(self, strategy: CompositeStrategyV4) -> ContractCheckResult:
        d = date(2026, 3, 5)
        ctx = _bull_context()
        a = _make_day2_cand("004090", 25, 25_000.0, gap_pct=-3.5, d1_chg=29.8, d1_to=120e9)
        b = _make_day2_cand("024060", 26, 28_000.0, gap_pct=-2.0, d1_chg=29.9, d1_to=90e9)
        c = _make_day2_cand("000440", 27, 30_000.0, gap_pct=-4.0, d1_chg=27.5, d1_to=150e9)
        strategy.on_day_open(d)
        r1 = [x.symbol for x in strategy.scanner.select_from_screener([*ctx, a, b, c])]
        strategy.on_day_open(d)
        r2 = [x.symbol for x in strategy.scanner.select_from_screener([c, b, *reversed(ctx), a])]
        ok = len(r1) == min(2, strategy.max_daily_positions) and r1 == r2 and r1[0] == "000440"
        return ContractCheckResult(
            "Determinism", "Cross-Sectional Permutation Invariance", ok,
            f"Identical ranking across input permutations: {r1}" if ok else f"Permutation drift: {r1} vs {r2}",
        )

    def verify_krx_ticks_and_upper_limit(self, strategy: CompositeStrategyV4) -> ContractCheckResult:
        d = date(2026, 3, 5)
        prices = [1_500.0, 3_200.0, 12_340.0, 34_550.0, 123_400.0, 312_500.0, 755_000.0]
        ok = True
        for px in prices:
            strategy.on_day_open(d)
            pos = Position(symbol="004090", quantity=10, avg_price=px, current_price=px, high_water_mark=px, low_water_mark=px, entry_dt=datetime(2026, 3, 5, 9, 15, 0))
            strategy.exit_policy.on_position_opened(pos)
            for tgt in (pos.stop_loss_price, pos.take_profit_price):
                tick = get_krx_tick_size(tgt)
                if tgt <= 0.0 or round(tgt) % tick != 0:
                    ok = False
        strategy.on_day_open(d)
        ul_px = krx_upper_limit_price(10_000.0)
        ul_cand = _make_day2_cand("999990", 25, 10_000.0, gap_pct=-2.0, d1_chg=29.8, d1_to=80e9)
        ul_cand.current_price = ul_px
        ul_sig = strategy.entry.evaluate_screener_entry(ul_cand, datetime(2026, 3, 5, 9, 15, 0))
        ok = ok and (ul_sig is None)
        return ContractCheckResult(
            "Market Rules", "KRX 7-Tier Ticks & Upper-Limit Guard", ok,
            "All SL/TP prices conform to 7-tier ticks; upper-limit entries rejected." if ok else "Tick or upper-limit violation.",
        )

    def verify_single_fire_and_rollback(self, strategy: CompositeStrategyV4) -> ContractCheckResult:
        d, dt = date(2026, 3, 5), datetime(2026, 3, 5, 9, 15, 0)
        cand = _make_day2_cand("004090", 25, 25_000.0, gap_pct=-3.0, d1_chg=29.5, d1_to=90e9)
        strategy.on_day_open(d)
        s1 = strategy.entry.evaluate_screener_entry(cand, dt)
        s2 = strategy.entry.evaluate_screener_entry(cand, dt)
        strategy.entry.rollback_entered_symbol(cand.symbol)
        s3 = strategy.entry.evaluate_screener_entry(cand, dt)
        ok = (s1 is not None) and (s2 is None) and (s3 is not None)
        return ContractCheckResult(
            "Lifecycle", "Single-Fire Entry & Rejection Rollback", ok,
            "Duplicate suppressed; rollback cleanly unlocks re-entry." if ok else "Single-fire/rollback broken.",
        )

    def verify_dual_bounds_bar1(self, strategy: CompositeStrategyV4) -> ContractCheckResult:
        d = date(2026, 3, 5)
        strategy.on_day_open(d, execution_mode="pessimistic")
        pos = Position(symbol="004090", quantity=100, avg_price=20_000.0, current_price=20_000.0, high_water_mark=20_000.0, low_water_mark=20_000.0, entry_dt=datetime(2026, 3, 5, 9, 15, 0))
        strategy.exit_policy.on_position_opened(pos)
        amb_bar = MinuteBar(symbol="004090", dt=datetime(2026, 3, 5, 9, 20, 0), open=20_000.0, high=pos.take_profit_price + 500, low=pos.stop_loss_price - 500, close=20_000.0, volume=100)
        p_sig = strategy.exit_policy.evaluate_exit(pos, bar=amb_bar)
        strategy.on_day_open(d, execution_mode="optimistic")
        o_sig = strategy.exit_policy.evaluate_exit(pos, bar=amb_bar)
        ok = bool(p_sig and o_sig and "SL" in p_sig.reason and "TP" in o_sig.reason and o_sig.order_type == OrderType.LIMIT)
        return ContractCheckResult(
            "Dual-Bounds", "Bar-1+ Ambiguity (SL-first vs TP-first)", ok,
            "Pessimistic prioritizes SL (MARKET); optimistic prioritizes TP (LIMIT)." if ok else f"Unexpected: p={p_sig}, o={o_sig}",
        )

    def verify_hard_timeout_before_1520(self, strategy: CompositeStrategyV4) -> ContractCheckResult:
        ht = getattr(strategy.exit_policy, "hard_timeout", None)
        d = date(2026, 3, 5)
        strategy.on_day_open(d)
        pos = Position(symbol="004090", quantity=100, avg_price=20_000.0, current_price=20_100.0, high_water_mark=20_200.0, low_water_mark=19_900.0, entry_dt=datetime(2026, 3, 5, 9, 15, 0))
        strategy.exit_policy.on_position_opened(pos)
        early = strategy.exit_policy.planned_live_exit_actions({"004090": pos}, datetime(2026, 3, 5, 11, 14, 0))
        due = strategy.exit_policy.planned_live_exit_actions({"004090": pos}, datetime(2026, 3, 5, 11, 15, 0))
        ok = bool(ht is not None and ht <= time(15, 18) and not early and len(due) == 1 and due[0][1] is True)
        return ContractCheckResult(
            "Session Guard", "Time Exit & Hard Timeout <= 15:18", ok,
            f"Hard timeout={ht}; scheduled exit cancels resting TP before 15:20 anchor." if ok else f"Timeout violated: ht={ht}, early={early}, due={due}",
        )

    def verify_late_open_skip_safety(self, strategy: CompositeStrategyV4) -> ContractCheckResult:
        feats = {"004090": SymbolFeatures(symbol="004090", prior_atr20_pct=0.05, prior_adto20=50e9, prev_close=25_000.0, prev_day_change_pct=29.8, prev_day_turnover=90e9)}
        strategy.on_day_open(
            date(2026, 11, 19),
            session=SessionSchedule(trade_date=date(2026, 11, 19), market_open_time=time(10, 0)),
            features=feats,
        )
        cand = _make_day2_cand("004090", 25, 25_000.0, gap_pct=-3.0, d1_chg=29.8, d1_to=90e9)
        sel = strategy.scanner.select_from_screener([*_bull_context(), cand])
        ok = len(sel) == 0
        return ContractCheckResult(
            "Calendar", "Late-Open (10:00) Day Safety Skip", ok,
            "Correctly skips 09:15 entry on 10:00 late-open sessions." if ok else f"Unexpected picks on late-open day: {sel}",
        )

    def verify_ast_dip_and_line_cap(self, strategy: CompositeStrategyV4) -> ContractCheckResult:
        _ = strategy
        return verify_strategy_modules_ast_dip(
            ("day2/scanner.py", "day2/entry.py", "day2/exit.py"),
            category="DIP / SRP",
            name="AST Pure-Sync Zero-I/O & <=300 Lines",
            ok_message="All 3 Day-2 modules pure sync, zero I/O, <=300 lines.",
        )
