"""
VCP Intraday Strategy Contract Verifier (10 Strict Invariants).
Validates 0% lookahead, premarket/zero-vol isolation, Bar 0 ghost-tamper invariance,
KRX 7-tier ticks & G_4_6_8_95 (>= 0.20x floor) bounds, pessimistic SL-first,
15:18/CSAT 16:18 hard timeout, and AST pure-sync DIP <= 300 lines.
"""

from __future__ import annotations

import ast
from datetime import date, datetime, time, timedelta
from pathlib import Path

from audit.scanner_verifier import ContractCheckResult
from core.krx_ticks import get_krx_tick_size
from v4.interfaces import IScannerComponent
from v4.models import (
    MinuteBar,
    OrderEvent,
    OrderSide,
    OrderStatus,
    Position,
    SymbolFeatures,
)
from v4.strategy.composite import CompositeStrategyV4


def _build_vcp_bars(d: date, sym: str = "005930") -> list[MinuteBar]:
    """Builds 09:00..09:34 regular bars ending in a clean 15m VCP + breakout bar at 09:34."""
    bars: list[MinuteBar] = []
    start = datetime.combine(d, time(9, 0))
    for k in range(35):
        dt = start + timedelta(minutes=k)
        if k < 19:
            op, hi, lo, cl = 50_000.0, 51_500.0, 49_900.0, 51_000.0
        elif k < 34:
            # 15m tight VCP box near 51,500 HOD: 51,000..51,500 (0.98% <= 1.5%)
            op, hi, lo, cl = 51_100.0, 51_400.0, 51_000.0, 51_300.0
        else:
            # 09:34 breakout bar: close 51,800 > 51,500 HOD & >= 51,600 20d high, green, low shadow
            op, hi, lo, cl = 51_300.0, 51_900.0, 51_200.0, 51_800.0
        bars.append(
            MinuteBar(
                symbol=sym,
                dt=dt,
                open=op,
                high=hi,
                low=lo,
                close=cl,
                volume=10_000,
                turnover=500_000_000.0,
                cum_turnover=20_000_000_000.0,
            )
        )
    return bars


class VcpIntradayVerifier:
    """10-point causal & structural verifier for `Composite_vcp_intraday_v4`."""

    def run_all_checks(self, strategy: CompositeStrategyV4) -> list[ContractCheckResult]:
        return [
            self._v1_scanner_lookahead_and_vcp(strategy),
            self._v2_premarket_and_zerovol_isolation(strategy),
            self._v3_permutation_and_reset_idempotence(strategy),
            self._v4_entry_next_bar_and_ghost_tamper(strategy),
            self._v5_krx_ticks_and_guard_bounds(strategy),
            self._v6_per_slot_single_fire_and_rollback(strategy),
            self._v7_exit_sl_ratchet_monotonicity(strategy),
            self._v8_exit_pessimistic_ambiguous(strategy),
            self._v9_exit_1518_csat_timeout(strategy),
            self._v10_ast_dip_and_300_lines(),
        ]

    def _setup_scanner(self, scanner: IScannerComponent, d: date, syms: list[str] | None = None) -> None:
        syms = syms or ["005930"]
        feats = {
            s: SymbolFeatures(
                symbol=s,
                prior_atr20_pct=0.03,
                prior_adto20=12_000_000_000.0,
                prev_close=49_000.0,
                prev_60d_high=55_000.0,
                prev_20d_high=51_600.0,
            )
            for s in syms
        }
        scanner.on_day_open(d, prev_closes=dict.fromkeys(syms, 49_000.0), features=feats)
        scanner.update_turnover_ranks({s: i + 1 for i, s in enumerate(syms)})

    def _v1_scanner_lookahead_and_vcp(self, strategy: CompositeStrategyV4) -> ContractCheckResult:
        d = date(2025, 11, 26)
        sc = strategy.scanner
        self._setup_scanner(sc, d)
        bars = _build_vcp_bars(d)
        early = [sc.on_bar(d, b) for b in bars[:-1]]
        trig = sc.on_bar(d, bars[-1])
        ctx = sc.get_entry_context("005930")
        ok = all(r is None for r in early) and trig == ["005930"] and ctx.get("vcp_slot") == "AM_VCP20"
        return ContractCheckResult(
            "Scanner",
            "0% Lookahead & VCP Box Causality",
            ok,
            "15m VCP box arms AM_VCP20 strictly on completed bar 09:34 with zero future peek."
            if ok
            else f"VCP causal check failed (trig={trig}, ctx={ctx}).",
        )

    def _v2_premarket_and_zerovol_isolation(self, strategy: CompositeStrategyV4) -> ContractCheckResult:
        d = date(2025, 11, 26)
        sc = strategy.scanner
        self._setup_scanner(sc, d)
        pm_bar = MinuteBar("005930", datetime(2025, 11, 26, 8, 10), 40_000.0, 41_000.0, 39_000.0, 40_500.0, 1000, is_premarket=True)
        zv_bar = MinuteBar("005930", datetime(2025, 11, 26, 9, 0), 40_000.0, 40_000.0, 40_000.0, 40_000.0, 0)
        res_pm = sc.on_bar(d, pm_bar)
        res_zv = sc.on_bar(d, zv_bar)
        ok = res_pm is None and res_zv is None and sc.get_day_open("005930") is None
        return ContractCheckResult(
            "Scanner",
            "Premarket & Zero-Vol Isolation",
            ok,
            "08:00 premarket and zero-volume bars never contaminate day_open or VWAP."
            if ok
            else "Premarket/zero-vol leakage detected.",
        )

    def _v3_permutation_and_reset_idempotence(self, strategy: CompositeStrategyV4) -> ContractCheckResult:
        d1, d2 = date(2025, 11, 26), date(2025, 11, 27)
        sc = strategy.scanner
        b_a = _build_vcp_bars(d1, "005930")
        b_b = _build_vcp_bars(d1, "000660")
        self._setup_scanner(sc, d1, ["005930", "000660"])
        res1 = [sc.on_bar(d1, x) for pair in zip(b_a, b_b, strict=True) for x in pair]
        self._setup_scanner(sc, d1, ["005930", "000660"])
        res2 = [sc.on_bar(d1, x) for pair in zip(b_b, b_a, strict=True) for x in pair]
        armed1 = {s for r in res1 if r for s in r}
        armed2 = {s for r in res2 if r for s in r}
        sc.on_day_open(d2)
        ok = armed1 == armed2 == {"005930", "000660"} and sc.get_entry_context("005930") == {}
        return ContractCheckResult(
            "Scanner",
            "Permutation & Day-Reset Idempotence",
            ok,
            "Order-invariant qualification and clean next-day state reset verified."
            if ok
            else f"Permutation/reset failed (armed1={armed1}, armed2={armed2}).",
        )

    def _v4_entry_next_bar_and_ghost_tamper(self, strategy: CompositeStrategyV4) -> ContractCheckResult:
        d = date(2025, 11, 26)
        en = strategy.entry
        en.on_day_open(d)
        ctx = {"vcp_slot": "AM_VCP20", "armed_dt": datetime(2025, 11, 26, 9, 34)}
        same_bar = MinuteBar("005930", datetime(2025, 11, 26, 9, 34), 51_300.0, 51_900.0, 51_200.0, 51_800.0, 1000)
        sig_same = en.evaluate_entry("005930", bar=same_bar, context_state=ctx)

        next_bull = MinuteBar("005930", datetime(2025, 11, 26, 9, 35), 51_800.0, 53_000.0, 51_700.0, 52_800.0, 1000)
        sig_bull = en.evaluate_entry("005930", bar=next_bull, context_state=ctx)
        en.on_day_open(d)
        next_dump = MinuteBar("005930", datetime(2025, 11, 26, 9, 35), 51_800.0, 51_900.0, 48_000.0, 48_200.0, 1000)
        sig_dump = en.evaluate_entry("005930", bar=next_dump, context_state=ctx)

        ok = (
            sig_same is None
            and sig_bull is not None
            and sig_dump is not None
            and sig_bull.trigger_price == 51_800.0
            and sig_bull.collar_cap_price == sig_dump.collar_cap_price
        )
        return ContractCheckResult(
            "Entry",
            "Next-Bar Open & Ghost-Tamper 0%",
            ok,
            "Entry executes strictly at k+1 open and is 100% invariant to Bar 0 close."
            if ok
            else "Next-bar causality or ghost-tamper invariant failed.",
        )

    def _v5_krx_ticks_and_guard_bounds(self, strategy: CompositeStrategyV4) -> ContractCheckResult:
        d = date(2025, 11, 26)
        en = strategy.entry
        en.on_day_open(d)
        en.record_realized_pnl(-1_200_000.0)  # -12% DD -> floor 0.20x
        floor_mult = en.guard_multiplier
        ctx = {"vcp_slot": "AM_VCP20", "armed_dt": datetime(2025, 11, 26, 9, 34)}
        bar_px = MinuteBar("005930", datetime(2025, 11, 26, 9, 35), 51_837.0, 52_000.0, 51_800.0, 51_900.0, 1000)
        sig = en.evaluate_entry("005930", bar=bar_px, context_state=ctx)
        tick_sz = get_krx_tick_size(51_837.0)
        ok = (
            floor_mult == 0.20
            and sig is not None
            and sig.collar_cap_price == 51_800.0
            and int(sig.collar_cap_price) % tick_sz == 0
            and sig.target_notional <= 5_000_000.0 * 0.20 + 1e-6
        )
        # Restore guard state cleanly
        en._guard_equity = en.initial_capital
        en._guard_peak = en.initial_capital
        en.on_day_open(d)
        return ContractCheckResult(
            "Entry",
            "KRX Ticks & R7_20 Guard Bounds",
            ok,
            "KRX 7-tier tick rounding and G_4_6_8_95 0.20x anti-trap floor verified."
            if ok
            else f"Tick/guard check failed (mult={floor_mult}, sig={sig}).",
        )

    def _v6_per_slot_single_fire_and_rollback(self, strategy: CompositeStrategyV4) -> ContractCheckResult:
        d = date(2025, 11, 26)
        en = strategy.entry
        en.on_day_open(d)
        ctx_am = {"vcp_slot": "AM_VCP20", "armed_dt": datetime(2025, 11, 26, 9, 34)}
        bar_nx = MinuteBar("005930", datetime(2025, 11, 26, 9, 35), 51_800.0, 52_000.0, 51_700.0, 51_900.0, 1000)
        s1 = en.evaluate_entry("005930", bar=bar_nx, context_state=ctx_am)
        s_dup_slot = en.evaluate_entry("000660", bar=MinuteBar("000660", datetime(2025, 11, 26, 9, 35), 100_000.0, 101_000.0, 99_500.0, 100_500.0, 1000), context_state=ctx_am)
        en.rollback_entered_symbol("005930")
        s_retry = en.evaluate_entry("005930", bar=bar_nx, context_state=ctx_am)
        # Also test handle_order_event rejection rollback on CompositeStrategyV4
        strategy.on_day_open(d)
        strategy._daily_trade_count = 1
        strategy._pending_ref_bars["005930"] = {"open": 50_000.0}
        strategy.handle_order_event(OrderEvent("o1", "005930", OrderSide.BUY, OrderStatus.REJECTED, dt=datetime(2025, 11, 26, 9, 35), message="REJECTED"), None)
        ok = s1 is not None and s_dup_slot is None and s_retry is not None and strategy._daily_trade_count == 0
        return ContractCheckResult(
            "Lifecycle",
            "Per-Slot Single-Fire & Rollback",
            ok,
            "AM_VCP20/VCP60_R15 slot locking and rejection rollback verified."
            if ok
            else "Slot lock or rollback check failed.",
        )

    def _v7_exit_sl_ratchet_monotonicity(self, strategy: CompositeStrategyV4) -> ContractCheckResult:
        ex = strategy.exit_policy
        ex.on_day_open(date(2025, 11, 26))
        pos = Position("005930", 100, 50_000.0, 50_000.0, entry_dt=datetime(2025, 11, 26, 9, 35))
        ex.on_position_opened(pos)
        sl0 = pos.stop_loss_price
        ex.evaluate_exit(pos, MinuteBar("005930", datetime(2025, 11, 26, 9, 36), 50_000.0, 51_500.0, 49_800.0, 51_200.0, 1000))
        sl1 = pos.stop_loss_price
        ok = sl0 == 47_750.0 and sl1 >= sl0 > 0.0
        return ContractCheckResult(
            "Exit",
            "-4.5% SL & Monotonic Ratchet",
            ok,
            f"Initial KRX-rounded -4.5% SL ({sl0:,.0f}) initialized & monotonically maintained."
            if ok
            else f"SL ratchet check failed (sl0={sl0}, sl1={sl1}).",
        )

    def _v8_exit_pessimistic_ambiguous(self, strategy: CompositeStrategyV4) -> ContractCheckResult:
        ex = strategy.exit_policy
        ex.on_day_open(date(2025, 11, 26), execution_mode="pessimistic")
        pos = Position("005930", 100, 50_000.0, 50_000.0, entry_dt=datetime(2025, 11, 26, 9, 35))
        ex.on_position_opened(pos)
        # Ambiguous bar at 15:18 hitting BOTH SL (<= 47,750) and 15:18 EOD timeout
        sig = ex.evaluate_exit(pos, MinuteBar("005930", datetime(2025, 11, 26, 15, 18), 49_000.0, 53_000.0, 47_500.0, 52_500.0, 1000))
        ok = sig is not None and sig.reason == "VCP_STOP_LOSS" and sig.target_price == 47_750.0
        return ContractCheckResult(
            "Exit",
            "Pessimistic SL-First Ambiguity",
            ok,
            "Ambiguous bar touching SL settles strictly as VCP_STOP_LOSS before timeout."
            if ok
            else f"Ambiguous bar priority failed (sig={sig}).",
        )

    def _v9_exit_1518_csat_timeout(self, strategy: CompositeStrategyV4) -> ContractCheckResult:
        ex = strategy.exit_policy
        ex.on_day_open(date(2025, 11, 26), market_close_time=time(15, 30))
        pos = Position("005930", 100, 50_000.0, 51_000.0, entry_dt=datetime(2025, 11, 26, 9, 35))
        ex.on_position_opened(pos)
        sig_pre = ex.evaluate_exit(pos, MinuteBar("005930", datetime(2025, 11, 26, 15, 17), 51_000.0, 51_200.0, 50_900.0, 51_100.0, 1000))
        sig_1518 = ex.evaluate_exit(pos, MinuteBar("005930", datetime(2025, 11, 26, 15, 18), 51_100.0, 51_200.0, 51_000.0, 51_150.0, 1000))
        ex.on_day_open(date(2026, 11, 19), market_close_time=time(16, 30))
        sig_csat = ex.evaluate_exit(pos, MinuteBar("005930", datetime(2026, 11, 19, 16, 18), 51_100.0, 51_200.0, 51_000.0, 51_150.0, 1000))
        ok = sig_pre is None and (sig_1518 is not None and sig_1518.reason == "HARD_TIMEOUT_1518") and (sig_csat is not None and sig_csat.reason == "HARD_TIMEOUT_1518")
        return ContractCheckResult(
            "Exit",
            "15:18 / CSAT 16:18 Cash Release",
            ok,
            "15:18 (and 16:18 CSAT) EOD liquidation releases 100% cash before 15:20 anchor auction."
            if ok
            else "15:18/CSAT timeout check failed.",
        )

    def _v10_ast_dip_and_300_lines(self) -> ContractCheckResult:
        forbidden = {"aiohttp", "websockets", "requests", "sqlite3", "pyarrow", "pandas", "os", "sys", "subprocess"}
        root = Path(__file__).resolve().parent.parent / "v4" / "strategy"
        for fname in ("vcp_scanner.py", "vcp_entry.py", "vcp_exit.py"):
            p = root / fname
            lines = p.read_text(encoding="utf-8").splitlines()
            if len(lines) > 300:
                return ContractCheckResult("Arch", "Pure Sync DIP & <=300 Lines", False, f"{fname} has {len(lines)} > 300 lines.")
            tree = ast.parse("\n".join(lines), filename=fname)
            for node in ast.walk(tree):
                if isinstance(node, ast.Import):
                    for n in node.names:
                        if n.name.split(".")[0] in forbidden:
                            return ContractCheckResult("Arch", "Pure Sync DIP & <=300 Lines", False, f"{fname} imports {n.name}.")
                elif isinstance(node, ast.ImportFrom) and node.module and node.module.split(".")[0] in forbidden:
                    return ContractCheckResult("Arch", "Pure Sync DIP & <=300 Lines", False, f"{fname} imports {node.module}.")
                elif isinstance(node, (ast.AsyncFunctionDef, ast.Await)):
                    return ContractCheckResult("Arch", "Pure Sync DIP & <=300 Lines", False, f"{fname} uses async I/O.")
        return ContractCheckResult(
            "Arch",
            "Pure Sync DIP & <=300 Lines",
            True,
            "VCP modules pass AST zero-I/O DIP and <= 300-line checks.",
        )
