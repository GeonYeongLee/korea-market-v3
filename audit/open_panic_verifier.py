"""
Opening Panic Mean-Reversion Strategy Contract Verifier (`open_panic_mr`).
Audits 8 invariants: pre-open 08:59 / Bar-0 causality, permutation invariance,
KRX 7-tier tick + auction LIMIT/KRX + upper-limit guard, single-fire/rollback,
09:10 time exit & hard timeout <= 09:14, Dual-Bounds determinism, late-open skip,
and AST pure-sync Zero-I/O DIP <= 300 lines.
"""

from __future__ import annotations

from datetime import date, datetime, time

from audit._common import ContractCheckResult, verify_strategy_modules_ast_dip
from core.krx_ticks import get_krx_tick_size, krx_upper_limit_price
from v4.models import (
    MinuteBar,
    OrderType,
    Position,
    ScreenerCandidate,
    SessionSchedule,
    SymbolFeatures,
    TickEvent,
)
from v4.strategy.composite import CompositeStrategyV4
from v4.strategy.open_panic_exit import OpenPanicExitV4


def _make_open_cand(
    sym: str,
    rank: int,
    prev_close: float,
    *,
    gap_pct: float = -8.0,
    p4d: float = -15.0,
    adto20: float = 10_000_000_000.0,
) -> ScreenerCandidate:
    d_open = prev_close * (1.0 + gap_pct / 100.0)
    return ScreenerCandidate(
        symbol=sym,
        as_of=datetime(2026, 3, 5, 8, 59, 0),
        turnover=0.0,
        turnover_rank=rank,
        day_open=d_open,
        day_high=d_open,
        day_low=d_open,
        current_price=d_open,
        prev_close=prev_close,
        change_pct=gap_pct,
        body_ret=0.0,
        metadata={"prev_4d_ret": p4d, "prior_adto20": adto20},
    )


class OpenPanicStrategyVerifier:
    """Contract verifier suite for `open_panic_mr` (`allow_overnight=False`)."""

    def run_all_checks(self, strategy: CompositeStrategyV4) -> list[ContractCheckResult]:
        return [
            self.verify_preopen_and_bar0_causality(strategy),
            self.verify_permutation_invariance(strategy),
            self.verify_krx_ticks_auction_and_upper_limit(strategy),
            self.verify_single_fire_and_rollback(strategy),
            self.verify_time_exit_and_hard_timeout(strategy),
            self.verify_dual_bounds_determinism(strategy),
            self.verify_late_open_skip_safety(strategy),
            self.verify_ast_dip_and_line_cap(strategy),
        ]

    def verify_preopen_and_bar0_causality(
        self, strategy: CompositeStrategyV4
    ) -> ContractCheckResult:
        d = date(2026, 3, 5)
        strategy.on_day_open(d)
        scan_ok = strategy.scanner.start_time == time(8, 59) and strategy.scanner.end_time == time(8, 59)
        pos = Position(
            symbol="004090", quantity=100, avg_price=20_000.0, current_price=20_000.0,
            high_water_mark=20_000.0, low_water_mark=20_000.0,
            entry_dt=datetime(2026, 3, 5, 9, 0, 0),
        )
        strategy.exit_policy.on_position_opened(pos)
        b0 = MinuteBar(symbol="004090", dt=datetime(2026, 3, 5, 9, 0, 0), open=20_000.0, high=24_000.0, low=19_500.0, close=23_000.0, volume=100)
        no_b0_exit = strategy.exit_policy.evaluate_exit(pos, bar=b0) is None
        br_exit = OpenPanicExitV4(hold_minutes=10, sl_pct=0.05, tp_pct=0.05)
        br_exit.on_day_open(d)
        pos_br = Position(
            symbol="004090", quantity=100, avg_price=20_000.0, current_price=20_000.0,
            high_water_mark=20_000.0, low_water_mark=20_000.0,
            entry_dt=datetime(2026, 3, 5, 9, 0, 0),
        )
        br_exit.on_position_opened(pos_br)
        no_tp = br_exit.evaluate_exit(pos_br, tick=TickEvent("004090", datetime(2026, 3, 5, 9, 0, 20), 25_000.0, 10)) is None
        sl_sig = br_exit.evaluate_exit(pos_br, tick=TickEvent("004090", datetime(2026, 3, 5, 9, 0, 40), pos_br.stop_loss_price, 10))
        ok = scan_ok and no_b0_exit and no_tp and bool(sl_sig and sl_sig.order_type == OrderType.MARKET)
        return ContractCheckResult(
            "Bar-0 Causality", "Pre-Open 08:59 & Bar-0 Causal Guard", ok,
            "Scan window=08:59; Bar 0 suppresses time-exit/TP while honoring optional SL." if ok else "Pre-open or Bar-0 guard violated.",
        )

    def verify_permutation_invariance(self, strategy: CompositeStrategyV4) -> ContractCheckResult:
        d = date(2026, 3, 5)
        a = _make_open_cand("004090", 1, 20_000.0, gap_pct=-7.5, p4d=-14.0)
        b = _make_open_cand("024060", 2, 20_000.0, gap_pct=-11.0, p4d=-18.0)
        c = _make_open_cand("000440", 3, 20_000.0, gap_pct=-9.0, p4d=-13.0)
        bad = _make_open_cand("005930", 4, 20_000.0, gap_pct=-15.0, p4d=-8.0)
        strategy.on_day_open(d)
        r1 = [x.symbol for x in strategy.scanner.select_from_screener([a, bad, b, c])]
        strategy.on_day_open(d)
        r2 = [x.symbol for x in strategy.scanner.select_from_screener([c, b, a, bad])]
        ok = len(r1) == min(2, strategy.max_daily_positions) and r1 == r2 and r1[0] == "024060"
        return ContractCheckResult(
            "Determinism", "Cross-Sectional Permutation Invariance", ok,
            f"Deepest gap ranked first identically across permutations: {r1}" if ok else f"Permutation drift: {r1} vs {r2}",
        )

    def verify_krx_ticks_auction_and_upper_limit(
        self, strategy: CompositeStrategyV4
    ) -> ContractCheckResult:
        d, dt = date(2026, 3, 5), datetime(2026, 3, 5, 8, 59, 0)
        ok = True
        for px in (2_340.0, 12_340.0, 34_550.0, 123_400.0, 312_500.0, 755_000.0):
            strategy.on_day_open(d)
            cand = _make_open_cand("004090", 1, px, gap_pct=-8.0)
            sig = strategy.entry.evaluate_screener_entry(cand, dt)
            if sig is None:
                ok = False
                continue
            for p in (sig.trigger_price, sig.collar_cap_price):
                if p <= 0.0 or round(p) % get_krx_tick_size(p) != 0:
                    ok = False
            if not (sig.is_auction and sig.exchange == "KRX" and sig.order_type == OrderType.LIMIT):
                ok = False
        strategy.on_day_open(d)
        ul_cand = _make_open_cand("999990", 1, 10_000.0, gap_pct=-8.0)
        ul_cand.current_price = krx_upper_limit_price(10_000.0)
        ok = ok and (strategy.entry.evaluate_screener_entry(ul_cand, dt) is None)
        return ContractCheckResult(
            "Market Rules", "KRX Ticks, Open-Auction & Upper Limit", ok,
            "Auction LIMIT/KRX + collar ticks valid; upper-limit entries rejected." if ok else "Tick/auction/upper-limit violation.",
        )

    def verify_single_fire_and_rollback(self, strategy: CompositeStrategyV4) -> ContractCheckResult:
        d, dt = date(2026, 3, 5), datetime(2026, 3, 5, 8, 59, 0)
        cand = _make_open_cand("004090", 1, 20_000.0, gap_pct=-8.0)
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

    def verify_time_exit_and_hard_timeout(
        self, strategy: CompositeStrategyV4
    ) -> ContractCheckResult:
        ht = getattr(strategy.exit_policy, "hard_timeout", None)
        d = date(2026, 3, 5)
        strategy.on_day_open(d)
        pos = Position(
            symbol="004090", quantity=100, avg_price=20_000.0, current_price=20_100.0,
            high_water_mark=20_200.0, low_water_mark=19_900.0,
            entry_dt=datetime(2026, 3, 5, 9, 0, 0),
        )
        strategy.exit_policy.on_position_opened(pos)
        early = strategy.exit_policy.planned_live_exit_actions({"004090": pos}, datetime(2026, 3, 5, 9, 9, 0))
        due = strategy.exit_policy.planned_live_exit_actions({"004090": pos}, datetime(2026, 3, 5, 9, 10, 0))
        ok = bool(ht is not None and ht <= time(9, 14) and not early and len(due) == 1 and due[0][1] is True)
        return ContractCheckResult(
            "Session Guard", "09:10 Exit & Hard Timeout <= 09:14", ok,
            f"Hard timeout={ht}; clears capital before 09:15 day2_gapdown." if ok else f"Timeout violated: ht={ht}, early={early}, due={due}",
        )

    def verify_dual_bounds_determinism(self, strategy: CompositeStrategyV4) -> ContractCheckResult:
        d = date(2026, 3, 5)
        strategy.on_day_open(d, execution_mode="pessimistic")
        pos = Position(
            symbol="004090", quantity=100, avg_price=20_000.0, current_price=20_000.0,
            high_water_mark=20_000.0, low_water_mark=20_000.0,
            entry_dt=datetime(2026, 3, 5, 9, 0, 0),
        )
        strategy.exit_policy.on_position_opened(pos)
        b_exit = MinuteBar("004090", datetime(2026, 3, 5, 9, 10, 0), 20_100.0, 20_200.0, 20_000.0, 20_150.0, 100)
        p_t = strategy.exit_policy.evaluate_exit(pos, bar=b_exit)
        strategy.on_day_open(d, execution_mode="optimistic")
        o_t = strategy.exit_policy.evaluate_exit(pos, bar=b_exit)
        br = OpenPanicExitV4(hold_minutes=10, sl_pct=0.05, tp_pct=0.05, execution_mode="pessimistic")
        br.on_day_open(d, execution_mode="pessimistic")
        p_br_pos = Position("004090", 100, 20_000.0, 20_000.0, 20_000.0, 20_000.0, entry_dt=datetime(2026, 3, 5, 9, 0, 0))
        br.on_position_opened(p_br_pos)
        amb = MinuteBar("004090", datetime(2026, 3, 5, 9, 2, 0), 20_000.0, 22_000.0, 18_000.0, 20_000.0, 100)
        p_br = br.evaluate_exit(p_br_pos, bar=amb)
        br.on_day_open(d, execution_mode="optimistic")
        o_br = br.evaluate_exit(p_br_pos, bar=amb)
        ok = bool(
            p_t and o_t and "TIME_EXIT" in p_t.reason and "TIME_EXIT" in o_t.reason
            and p_br and o_br and "SL" in p_br.reason and "TP" in o_br.reason and o_br.order_type == OrderType.LIMIT
        )
        return ContractCheckResult(
            "Dual-Bounds", "Time-Exit & Bracket Ambiguity Bounds", ok,
            "Pure time exit deterministic; optional brackets honor SL-first vs TP-first." if ok else f"Unexpected: p={p_br}, o={o_br}",
        )

    def verify_late_open_skip_safety(self, strategy: CompositeStrategyV4) -> ContractCheckResult:
        feats = {"004090": SymbolFeatures(symbol="004090", prior_atr20_pct=0.05, prior_adto20=20e9, prev_close=20_000.0, prev_4d_ret=-18.0)}
        strategy.on_day_open(
            date(2026, 11, 19),
            session=SessionSchedule(trade_date=date(2026, 11, 19), market_open_time=time(10, 0)),
            features=feats,
        )
        cand = _make_open_cand("004090", 1, 20_000.0, gap_pct=-8.0, p4d=-18.0, adto20=20e9)
        sel = strategy.scanner.select_from_screener([cand])
        ok = len(sel) == 0 and not strategy.scanner.requested_extra_symbols()
        return ContractCheckResult(
            "Calendar", "Late-Open (10:00) Day Safety Skip", ok,
            "Correctly skips 08:59/09:00 entry on 10:00 late-open sessions." if ok else f"Unexpected picks: {sel}",
        )

    def verify_ast_dip_and_line_cap(self, strategy: CompositeStrategyV4) -> ContractCheckResult:
        _ = strategy
        return verify_strategy_modules_ast_dip(
            ("open_panic_scanner.py", "open_panic_entry.py", "open_panic_exit.py"),
            category="DIP / SRP",
            name="AST Pure-Sync Zero-I/O & <=300 Lines",
            ok_message="All 3 Open-Panic modules pure sync, zero I/O, <=300 lines.",
        )
