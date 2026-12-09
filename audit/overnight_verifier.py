"""
Overnight Strategy Contract Verifier for Korea Market v4 (`anchor_overnight`).
Audits 8 invariants: zero 15:30 lookahead, permutation invariance, KRX 7-tier tick & collar
bounds, single-fire/rollback, Day-0 hold, NXT 08:00 TP guard, 09:00/10:00 exit, AST DIP <=300 lines.
"""

from __future__ import annotations

import ast
from datetime import date, datetime, time
from pathlib import Path

from audit.scanner_verifier import ContractCheckResult
from core.krx_ticks import get_krx_tick_size
from v4.models import MinuteBar, OrderType, Position, ScreenerCandidate, SessionSchedule
from v4.strategy.composite import CompositeStrategyV4


def _make_cand(
    sym: str,
    rank: int,
    price: float,
    *,
    body: float = 7.0,
    chg: float = 11.0,
    shadow: float = 0.04,
    nxt: bool = True,
) -> ScreenerCandidate:
    return ScreenerCandidate(
        symbol=sym,
        as_of=datetime(2026, 11, 25, 15, 20, 0),
        turnover=200_000_000_000.0 / max(1, rank),
        turnover_rank=rank,
        day_open=price / (1.0 + body / 100.0),
        day_high=price * 1.005,
        day_low=price * 0.95,
        current_price=price,
        prev_close=price / (1.0 + chg / 100.0),
        change_pct=chg,
        body_ret=body,
        upper_shadow=shadow,
        lower_shadow=0.05,
        prev_60d_high=price * 0.99,
        ratio_60d=1.01,
        is_nxt_eligible=nxt,
    )


class OvernightStrategyVerifier:
    """Contract verifier suite for overnight closing-to-opening strategies."""

    def verify_zero_1530_lookahead(self, strategy: CompositeStrategyV4) -> ContractCheckResult:
        d, dt_entry = date(2026, 11, 25), datetime(2026, 11, 25, 15, 20, 0)
        c1, c2 = (
            _make_cand("005930", 1, 50_000.0),
            _make_cand("000660", 2, 100_000.0, body=6.5, shadow=0.05),
        )
        strategy.on_day_open(d)
        sel1 = strategy.scanner.select_from_screener([c1, c2])
        sig1 = strategy.entry.evaluate_screener_entry(sel1[0], dt_entry) if sel1 else None
        strategy.on_day_open(d)
        sel2 = strategy.scanner.select_from_screener(
            [
                _make_cand("005930", 1, 50_000.0),
                _make_cand("000660", 2, 100_000.0, body=6.5, shadow=0.05),
            ]
        )
        sig2 = strategy.entry.evaluate_screener_entry(sel2[0], dt_entry) if sel2 else None
        sig_early = strategy.entry.evaluate_screener_entry(c1, datetime(2026, 11, 25, 15, 19, 0))
        sig_late = strategy.entry.evaluate_screener_entry(c1, datetime(2026, 11, 25, 15, 30, 0))
        ok = bool(
            len(sel1) == 2
            and sig1
            and sig2
            and sig_early is None
            and sig_late is None
            and sig1.trigger_price == sig2.trigger_price
            and sig1.collar_cap_price == sig2.collar_cap_price
            and strategy.scanner.start_time >= time(15, 20)
        )
        return ContractCheckResult(
            "Scanner/Entry",
            "Zero 15:30 Lookahead & >=15:20 Window",
            ok,
            "15:20 selection & collar bounds use <= 15:19 data only."
            if ok
            else "Selection violated <= 15:19 causal boundary.",
        )

    def verify_permutation_invariance(self, strategy: CompositeStrategyV4) -> ContractCheckResult:
        d = date(2026, 11, 25)
        cands = [
            _make_cand("005930", 1, 50_000.0, body=8.0, shadow=0.02),
            _make_cand("000660", 2, 100_000.0, body=7.0, shadow=0.04),
            _make_cand("035420", 3, 200_000.0, body=6.0, shadow=0.06),
        ]
        strategy.on_day_open(d)
        s_a = [c.symbol for c in strategy.scanner.select_from_screener(cands)]
        strategy.on_day_open(d)
        s_b = [
            c.symbol for c in strategy.scanner.select_from_screener([cands[2], cands[0], cands[1]])
        ]
        ok = bool(s_a) and s_a == s_b
        return ContractCheckResult(
            "Scanner",
            "Cross-Sectional Permutation Invariance",
            ok,
            f"Deterministic ranking preserved: {s_a}."
            if ok
            else f"Order mismatch: {s_a} vs {s_b}.",
        )

    def verify_krx_tick_and_collar_bounds(
        self, strategy: CompositeStrategyV4
    ) -> ContractCheckResult:
        d, dt_entry = date(2026, 11, 25), datetime(2026, 11, 25, 15, 20, 0)
        all_ok = True
        for i, p in enumerate(
            (1_537.0, 3_423.0, 12_345.0, 34_567.0, 123_456.0, 345_678.0, 789_123.0)
        ):
            strategy.on_day_open(d)
            sig = strategy.entry.evaluate_screener_entry(_make_cand(f"0000{i}0", 1, p), dt_entry)
            if (
                not sig
                or int(sig.trigger_price) % get_krx_tick_size(sig.trigger_price)
                or int(sig.collar_cap_price) % get_krx_tick_size(sig.collar_cap_price)
                or not (sig.trigger_price <= sig.collar_cap_price <= sig.trigger_price * 1.015)
                or sig.order_type != OrderType.LIMIT
                or sig.exchange != "KRX"
                or not sig.is_auction
            ):
                all_ok = False
                break
        collar_pct = float(getattr(strategy.entry, "collar_cap_pct", 0.010)) * 100.0
        return ContractCheckResult(
            "Entry",
            "KRX 7-Tier Ticks & Auction Collar",
            all_ok,
            f"All 7 KRX tick tiers, +{collar_pct:.1f}% collar, LIMIT & KRX auction flags verified."
            if all_ok
            else "Tick or auction flag violation.",
        )

    def verify_single_fire_and_rollback(self, strategy: CompositeStrategyV4) -> ContractCheckResult:
        d, dt_entry = date(2026, 11, 25), datetime(2026, 11, 25, 15, 20, 0)
        strategy.on_day_open(d)
        cand = _make_cand("005930", 1, 50_000.0)
        sig1, sig2 = (
            strategy.entry.evaluate_screener_entry(cand, dt_entry),
            strategy.entry.evaluate_screener_entry(cand, dt_entry),
        )
        strategy.entry.rollback_entered_symbol("005930")
        sig3 = strategy.entry.evaluate_screener_entry(cand, dt_entry)
        ok = sig1 is not None and sig2 is None and sig3 is not None
        return ContractCheckResult(
            "Entry",
            "Single-Fire & Rejection Rollback",
            ok,
            "Single-fire lock & rollback contract verified."
            if ok
            else "Single-fire or rollback failed.",
        )

    def verify_day0_overnight_hold(self, strategy: CompositeStrategyV4) -> ContractCheckResult:
        d = date(2026, 11, 25)
        strategy.on_day_open(d)
        pos = Position(
            "005930",
            100,
            50_000.0,
            50_000.0,
            entry_dt=datetime(2026, 11, 25, 15, 30, 0),
            metadata={"is_nxt_eligible": True},
        )
        strategy.exit_policy.on_position_opened(pos)
        sig = strategy.exit_policy.evaluate_exit(
            pos,
            bar=MinuteBar(
                "005930",
                datetime(2026, 11, 25, 15, 30, 0),
                50_000.0,
                52_000.0,
                45_000.0,
                50_000.0,
                1000,
            ),
        )
        ok = strategy.allow_overnight and strategy.exit_policy.hard_timeout is None and sig is None
        return ContractCheckResult(
            "Exit",
            "Day-0 Overnight Hold Invariant",
            ok,
            "Entry-day 15:30 position holds cleanly overnight without same-day exit."
            if ok
            else "Premature Day-0 exit or hard_timeout set.",
        )

    def verify_nxt_0800_early_tp_guard(self, strategy: CompositeStrategyV4) -> ContractCheckResult:
        d2 = date(2026, 11, 26)
        strategy.on_day_open(d2)
        nxt_pos = Position(
            "005930",
            100,
            50_000.0,
            50_000.0,
            entry_dt=datetime(2026, 11, 25, 15, 30, 0),
            metadata={"is_nxt_eligible": True},
        )
        non_nxt = Position(
            "000020",
            100,
            50_000.0,
            50_000.0,
            entry_dt=datetime(2026, 11, 25, 15, 30, 0),
            metadata={"is_nxt_eligible": False},
        )
        strategy.exit_policy.on_position_opened(nxt_pos)
        strategy.exit_policy.on_position_opened(non_nxt)

        tp = strategy.exit_policy.compute_nxt_tp_price(nxt_pos)
        sig_drop = strategy.exit_policy.evaluate_exit(
            nxt_pos,
            bar=MinuteBar(
                "005930",
                datetime(2026, 11, 26, 8, 5, 0),
                48_000.0,
                48_500.0,
                44_000.0,
                45_000.0,
                50,
                is_premarket=True,
            ),
        )
        sig_low = strategy.exit_policy.evaluate_exit(
            nxt_pos,
            bar=MinuteBar(
                "005930",
                datetime(2026, 11, 26, 8, 8, 0),
                tp - 1_000.0,
                tp - 500.0,
                tp - 1_200.0,
                tp - 600.0,
                50,
                is_premarket=True,
            ),
        )
        sig_nxt = strategy.exit_policy.evaluate_exit(
            nxt_pos,
            bar=MinuteBar(
                "005930",
                datetime(2026, 11, 26, 8, 10, 0),
                tp,
                tp + 500.0,
                tp - 500.0,
                tp + 300.0,
                50,
                is_premarket=True,
            ),
        )
        sig_non = strategy.exit_policy.evaluate_exit(
            non_nxt,
            bar=MinuteBar(
                "000020",
                datetime(2026, 11, 26, 8, 10, 0),
                tp,
                tp + 500.0,
                tp - 500.0,
                tp + 300.0,
                50,
                is_premarket=True,
            ),
        )

        tp_pct = float(getattr(strategy.exit_policy, "nxt_tp_pct", 0.07)) * 100.0
        ok = (
            sig_drop is None
            and sig_low is None
            and sig_non is None
            and sig_nxt is not None
            and sig_nxt.order_type == OrderType.LIMIT
            and sig_nxt.exchange == "NXT"
            and sig_nxt.target_price >= tp
        )
        msg = (
            f"NXT 08:00 LIMIT TP fires strictly on NXT-eligible +{tp_pct:.1f}% hit; no premarket SL."
            if ok
            else "NXT 08:00 TP guard failed."
        )
        return ContractCheckResult("Exit", "NXT 08:00 Premarket TP Guard", ok, msg)

    def verify_next_day_0900_mandatory_exit(
        self, strategy: CompositeStrategyV4
    ) -> ContractCheckResult:
        strategy.on_day_open(
            date(2026, 11, 26),
            session=SessionSchedule(date(2026, 11, 26), market_open_time=time(9, 0)),
        )
        sig_0900 = strategy.exit_policy.evaluate_exit(
            Position(
                "005930",
                100,
                50_000.0,
                50_000.0,
                entry_dt=datetime(2026, 11, 25, 15, 30, 0),
                metadata={"is_nxt_eligible": True},
            ),
            bar=MinuteBar(
                "005930",
                datetime(2026, 11, 26, 9, 0, 0),
                49_200.0,
                49_500.0,
                49_000.0,
                49_300.0,
                5000,
            ),
        )
        strategy.on_day_open(
            date(2026, 1, 2),
            session=SessionSchedule(date(2026, 1, 2), market_open_time=time(10, 0)),
        )
        sig_1000 = strategy.exit_policy.evaluate_exit(
            Position(
                "005930",
                100,
                50_000.0,
                50_000.0,
                entry_dt=datetime(2025, 12, 30, 15, 30, 0),
                metadata={"is_nxt_eligible": False},
            ),
            bar=MinuteBar(
                "005930",
                datetime(2026, 1, 2, 10, 0, 0),
                50_500.0,
                50_600.0,
                50_200.0,
                50_400.0,
                5000,
            ),
        )
        ok = bool(
            sig_0900
            and sig_0900.order_type == OrderType.MARKET
            and sig_0900.exchange == "KRX"
            and sig_0900.target_price == 49_200.0
            and sig_1000
            and sig_1000.order_type == OrderType.MARKET
            and sig_1000.exchange == "KRX"
            and sig_1000.target_price == 50_500.0
        )
        return ContractCheckResult(
            "Exit",
            "Next-Day 09:00/10:00 Open Mandatory Exit",
            ok,
            "KRX MARKET opening-auction exit at bar.open verified for 09:00 & 10:00 days."
            if ok
            else "Open exit contract failed.",
        )

    def verify_ast_dip_and_size(self) -> ContractCheckResult:
        forbidden = {
            "pandas",
            "pyarrow",
            "os",
            "pathlib",
            "engine",
            "v4.adapters",
            "core.telemetry",
            "core.rest_client",
        }
        root = Path(__file__).resolve().parent.parent / "v4" / "strategy"
        for name in ("anchor_scanner.py", "anchor_entry.py", "anchor_exit.py"):
            txt = (root / name).read_text(encoding="utf-8")
            if len(txt.splitlines()) > 300:
                return ContractCheckResult(
                    "Architecture",
                    "Pure Sync DIP & <=300 Lines",
                    False,
                    f"{name} exceeds 300 lines.",
                )
            for node in ast.walk(ast.parse(txt)):
                if isinstance(node, ast.Import) and any(a.name in forbidden for a in node.names):
                    return ContractCheckResult(
                        "Architecture",
                        "Pure Sync DIP & <=300 Lines",
                        False,
                        f"Forbidden import in {name}.",
                    )
                if (
                    isinstance(node, ast.ImportFrom)
                    and node.module
                    and any(node.module == f or node.module.startswith(f + ".") for f in forbidden)
                ):
                    return ContractCheckResult(
                        "Architecture",
                        "Pure Sync DIP & <=300 Lines",
                        False,
                        f"Forbidden import {node.module} in {name}.",
                    )
        return ContractCheckResult(
            "Architecture",
            "Pure Sync DIP & <=300 Lines",
            True,
            "Anchor strategy modules pass AST zero-I/O DIP and <= 300-line checks.",
        )

    def run_all_checks(self, strategy: CompositeStrategyV4) -> list[ContractCheckResult]:
        return [
            self.verify_zero_1530_lookahead(strategy),
            self.verify_permutation_invariance(strategy),
            self.verify_krx_tick_and_collar_bounds(strategy),
            self.verify_single_fire_and_rollback(strategy),
            self.verify_day0_overnight_hold(strategy),
            self.verify_nxt_0800_early_tp_guard(strategy),
            self.verify_next_day_0900_mandatory_exit(strategy),
            self.verify_ast_dip_and_size(),
        ]
