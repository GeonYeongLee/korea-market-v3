"""
Overnight Strategy Contract Verifier for Korea Market v4 (`anchor_overnight`).
Audits 8 invariants: zero 15:30 lookahead, permutation invariance, KRX 7-tier tick & collar
bounds, single-fire/rollback, Day-0 hold, premarket no-intervention, KRX-open gap exit, AST DIP <=300 lines.
"""

from __future__ import annotations

import ast
from dataclasses import dataclass, field
from datetime import date, datetime, time
from pathlib import Path
from typing import Any

from core.krx_ticks import get_krx_tick_size
from v4.models import ExitSignal, MinuteBar, OrderType, Position, ScreenerCandidate, SessionSchedule
from v4.strategy.composite import CompositeStrategyV4


@dataclass(slots=True)
class ContractCheckResult:
    """Individual contract verification result."""

    category: str
    name: str
    passed: bool
    message: str
    details: dict[str, Any] = field(default_factory=dict)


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

    def verify_no_premarket_intervention(
        self, strategy: CompositeStrategyV4
    ) -> ContractCheckResult:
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
        assert nxt_pos.take_profit_price == 0.0
        assert non_nxt.take_profit_price == 0.0

        def _pre_bar(sym: str, dt: datetime, spike: bool) -> MinuteBar:
            # A +7.6% premarket spike (53,800) must not fire anything; a -10% print neither.
            base = 53_800.0 if spike else 45_000.0
            return MinuteBar(
                sym, dt, base - 300.0, base, base - 600.0, base - 200.0, 50, is_premarket=True
            )

        # Before premarket_exit_time (e.g. 08:00-08:10), neither NXT nor non-NXT may fire.
        pm_exit_t = getattr(strategy.exit_policy, "premarket_exit_time", None)
        pre_sigs = [
            strategy.exit_policy.evaluate_exit(
                nxt_pos, bar=_pre_bar("005930", datetime(2026, 11, 26, 8, 5, 0), spike=False)
            ),
            strategy.exit_policy.evaluate_exit(
                nxt_pos, bar=_pre_bar("005930", datetime(2026, 11, 26, 8, 10, 0), spike=True)
            ),
            strategy.exit_policy.evaluate_exit(
                non_nxt, bar=_pre_bar("000020", datetime(2026, 11, 26, 8, 10, 0), spike=True)
            ),
            strategy.exit_policy.evaluate_exit(
                non_nxt, bar=_pre_bar("000020", datetime(2026, 11, 26, 8, 35, 0), spike=True)
            ),
        ]
        planned_pre = strategy.exit_policy.planned_live_exit_actions(
            {"005930": nxt_pos, "000020": non_nxt}, datetime(2026, 11, 26, 8, 0, 0)
        )
        pm_contract_ok = True
        if pm_exit_t is not None and strategy.enable_premarket:
            # Loss at 08:30 must NOT exit on NXT (waits for KRX 08:55).
            loss_sig = strategy.exit_policy.evaluate_exit(
                nxt_pos, bar=_pre_bar("005930", datetime(2026, 11, 26, 8, 30, 0), spike=False)
            )
            # Profit at 08:31 must emit NXT LIMIT sell rounded to KRX tick.
            prof_sig = strategy.exit_policy.evaluate_exit(
                nxt_pos, bar=_pre_bar("005930", datetime(2026, 11, 26, 8, 31, 0), spike=True)
            )
            pm_contract_ok = (
                loss_sig is None
                and prof_sig is not None
                and prof_sig.exchange == "NXT"
                and prof_sig.order_type == OrderType.LIMIT
                and not prof_sig.is_auction
                and int(prof_sig.target_price) % get_krx_tick_size(prof_sig.target_price) == 0
                and prof_sig.target_price <= 53_600.0
            )
        else:
            pm_contract_ok = (
                strategy.exit_policy.evaluate_exit(
                    nxt_pos, bar=_pre_bar("005930", datetime(2026, 11, 26, 8, 50, 0), spike=True)
                )
                is None
            )

        # 08:55 opening-call reservation must still fire for BOTH NXT (fallback) & non-NXT!
        hold = int(getattr(strategy.exit_policy, "hold_minutes", 0))
        planned_reserve = strategy.exit_policy.planned_live_exit_actions(
            {"005930": nxt_pos, "000020": non_nxt}, datetime(2026, 11, 26, 8, 55, 0)
        )
        reserve_ok = (
            len(planned_reserve) == 2
            and all(
                s.reason == "KRX_OPEN_AUCTION_RESERVE_EXIT" and s.is_auction and cancel_s
                for s, cancel_s in planned_reserve
            )
            if hold == 0
            else planned_reserve == []
        )
        ok = (
            all(s is None for s in pre_sigs)
            and planned_pre == []
            and pm_contract_ok
            and reserve_ok
            and nxt_pos.take_profit_price == 0.0
            and non_nxt.take_profit_price == 0.0
        )
        msg = (
            "NXT 08:30 profit LIMIT (KRX tick), non-NXT premarket block, and 08:55 KRX fallback verified."
            if (ok and pm_exit_t is not None and strategy.enable_premarket)
            else (
                "Premarket price action never intervenes for NXT or non-NXT; 08:55 reserve verified."
                if ok
                else "Premarket contract check failed."
            )
        )
        return ContractCheckResult("Exit", "Premarket & NXT Fallback Contract", ok, msg)

    def verify_next_day_0900_mandatory_exit(
        self, strategy: CompositeStrategyV4
    ) -> ContractCheckResult:
        """Gap-based open exit honoring ``hold_minutes`` and the deep-gap tier.

        (a) gap>=0: the 09:00 bar exits MARKET at bar.open = recorded open.
        (b) gap<0 (but above the deep-gap threshold when configured): held
            until open+hold_minutes, then MARKET@close. The profile default is
            30 for standalone anchor_overnight and 0 for combined (09:00 cash
            release for all_weather's 09:01 window — see
            reports/anchor_hold_review/); the contract must hold for whichever
            value the strategy was built with.
        (c) gap at/below ``deep_gap_exit_pct`` (standalone default -5.0):
            immediate MARKET exit at the open, never held.
        (d) 10:00 regular open shifts the hold expiry by the same offset.
        """
        hold = int(getattr(strategy.exit_policy, "hold_minutes", 30))
        deep_gap = getattr(strategy.exit_policy, "deep_gap_exit_pct", None)
        hold_expiry = time(9, 0) if hold == 0 else time(9, 30)
        hold_expiry_late = time(10, 0) if hold == 0 else time(10, 30)
        # (a) gap>=0 immediate exit at the recorded open.
        strategy.on_day_open(
            date(2026, 11, 26),
            session=SessionSchedule(date(2026, 11, 26), market_open_time=time(9, 0)),
        )
        pos_up = Position(
            "005930",
            100,
            50_000.0,
            50_000.0,
            entry_dt=datetime(2026, 11, 25, 15, 30, 0),
            metadata={"is_nxt_eligible": True},
        )
        sig_up = strategy.exit_policy.evaluate_exit(
            pos_up,
            bar=MinuteBar(
                "005930",
                datetime(2026, 11, 26, 9, 0, 0),
                50_500.0,
                50_600.0,
                50_200.0,
                50_400.0,
                5000,
            ),
        )

        # (b) gap<0: held at 09:00, exits at 09:30 bargain close.
        # Distinct symbol: note_regular_open_price keeps only the first recorded
        # open per symbol/day, so reusing "005930" would retain case (a)'s 50500
        # and misclassify this 49200 open as gap>=0.
        pos_dn = Position(
            "000660",
            100,
            50_000.0,
            50_000.0,
            entry_dt=datetime(2026, 11, 25, 15, 30, 0),
            metadata={"is_nxt_eligible": True},
        )
        sig_dn_0900 = strategy.exit_policy.evaluate_exit(
            pos_dn,
            bar=MinuteBar(
                "000660",
                datetime(2026, 11, 26, 9, 0, 0),
                49_200.0,
                49_500.0,
                49_000.0,
                49_300.0,
                5000,
            ),
        )
        sig_dn_0930 = strategy.exit_policy.evaluate_exit(
            pos_dn,
            bar=MinuteBar(
                "000660",
                datetime.combine(date(2026, 11, 26), hold_expiry),
                49_800.0,
                50_100.0,
                49_700.0,
                50_000.0,
                5000,
            ),
        )

        # (c) Deep-gap tier (must run before (d) shifts the market open to 10:00):
        # open at -6.0% vs avg -> immediate exit when the threshold is
        # configured at/above the gap; held otherwise.
        def _is_auction_exit(sig: ExitSignal | None, px: float) -> bool:
            return bool(
                sig
                and sig.order_type == OrderType.MARKET
                and sig.exchange == "KRX"
                and sig.reason == "KRX_OPEN_AUCTION_RESERVE_EXIT"
                and sig.is_auction
                and sig.target_price == px
            )

        def _is_gap_exit(sig: ExitSignal | None, px: float) -> bool:
            return bool(
                sig
                and sig.order_type == OrderType.MARKET
                and sig.exchange == "KRX"
                and not sig.is_auction
                and sig.reason == "KRX_OPEN_GAP_EXIT"
                and sig.target_price == px
            )

        def _is_neg_hold_exit(sig: ExitSignal | None, px: float) -> bool:
            return bool(
                sig
                and sig.order_type == OrderType.MARKET
                and sig.exchange == "KRX"
                and sig.reason == "KRX_OPEN_GAP_NEG_HOLD_EXIT"
                and sig.target_price == px
            )

        pos_deep = Position(
            "035420",
            100,
            50_000.0,
            50_000.0,
            entry_dt=datetime(2026, 11, 25, 15, 30, 0),
            metadata={"is_nxt_eligible": True},
        )
        sig_deep = strategy.exit_policy.evaluate_exit(
            pos_deep,
            bar=MinuteBar(
                "035420",
                datetime(2026, 11, 26, 9, 0, 0),
                47_000.0,
                47_200.0,
                46_800.0,
                47_100.0,
                5000,
            ),
        )
        if hold == 0:
            deep_ok = _is_auction_exit(sig_deep, 47_000.0)
        elif deep_gap is None:
            deep_ok = sig_deep is None
        else:
            deep_ok = _is_gap_exit(sig_deep, 47_100.0)

        # (d) 10:00 open shifts the hold expiry by the same offset.
        strategy.on_day_open(
            date(2026, 1, 2),
            session=SessionSchedule(date(2026, 1, 2), market_open_time=time(10, 0)),
        )
        pos_1000 = Position(
            "005930",
            100,
            50_000.0,
            50_000.0,
            entry_dt=datetime(2025, 12, 30, 15, 30, 0),
            metadata={"is_nxt_eligible": False},
        )
        sig_1000_open = strategy.exit_policy.evaluate_exit(
            pos_1000,
            bar=MinuteBar(
                "005930",
                datetime(2026, 1, 2, 10, 0, 0),
                49_200.0,
                49_500.0,
                49_000.0,
                49_300.0,
                5000,
            ),
        )
        sig_1000_hold = strategy.exit_policy.evaluate_exit(
            pos_1000,
            bar=MinuteBar(
                "005930",
                datetime.combine(date(2026, 1, 2), hold_expiry_late),
                49_800.0,
                50_100.0,
                49_700.0,
                50_000.0,
                5000,
            ),
        )

        if hold == 0:
            ok = bool(
                _is_auction_exit(sig_up, 50_500.0)
                and _is_auction_exit(sig_dn_0900, 49_200.0)
                and _is_auction_exit(sig_1000_open, 49_200.0)
                and deep_ok
            )
        else:
            ok = bool(
                _is_gap_exit(sig_up, 50_400.0)
                and sig_dn_0900 is None
                and _is_neg_hold_exit(sig_dn_0930, 50_000.0)
                and sig_1000_open is None
                and _is_neg_hold_exit(sig_1000_hold, 50_000.0)
                and deep_ok
            )
        return ContractCheckResult(
            "Exit",
            "Next-Day KRX Open Gap Exit (09:00/10:00)",
            ok,
            f"gap>=0 immediate MARKET@open; gap<0 held to open+{hold}m MARKET@close verified."
            if ok
            else "Open gap exit contract failed.",
        )

    def verify_ast_dip_and_size(self) -> ContractCheckResult:
        forbidden = {
            "pandas",
            "pyarrow",
            "os",
            "pathlib",
            "engine",
            "v4.reporting",
            "v4.adapters",
            "core.telemetry",
            "core.rest_client",
        }
        root = Path(__file__).resolve().parent.parent / "v4" / "strategy"
        for name in ("anchor_scanner.py", "anchor_scoring.py", "anchor_entry.py", "anchor_exit.py"):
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
            self.verify_no_premarket_intervention(strategy),
            self.verify_next_day_0900_mandatory_exit(strategy),
            self.verify_ast_dip_and_size(),
        ]
