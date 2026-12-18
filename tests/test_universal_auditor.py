"""
Unit and Contract Verification Tests for UniversalStrategyAuditor (Korea Market v4).
Verifies both production CompositeStrategyV4 compliance and fault-injection detection power.
"""

from __future__ import annotations

import argparse
from datetime import date, time
from typing import Any

from audit.entry_verifier import EntryContractVerifier
from audit.exit_verifier import ExitContractVerifier
from audit.scanner_verifier import ScannerContractVerifier
from audit.universal_auditor import UniversalStrategyAuditor
from v4.interfaces import IEntryComponent, IExitComponent, IScannerComponent
from v4.models import (
    ConditionCandidate,
    EntrySignal,
    ExecutionMode,
    ExitSignal,
    IntradaySnapshot,
    MinuteBar,
    OrderType,
    Position,
    SymbolFeatures,
    TickEvent,
)
from v4.strategy.composite import CompositeStrategyV4
from v4.strategy.factory import build_v4_strategy

# ============================================================================
# 1. Faulty Mock Components (for Verifier Defect Detection Verification)
# ============================================================================


class BuggyLookaheadScanner(IScannerComponent):
    """Buggy Scanner that alters past candidate decision based on future bars."""

    name = "buggy_lookahead_scanner"

    def __init__(self) -> None:
        self._history: list[MinuteBar] = []

    def on_day_open(
        self,
        current_date: date,
        prev_closes: dict[str, float] | None = None,
        features: dict[str, SymbolFeatures] | None = None,
        market_open_time: time = time(9, 0),
        market_close_time: time = time(15, 30),
        execution_mode: ExecutionMode | None = None,
    ) -> None:
        self._history.clear()

    def on_bar(self, current_date: date, bar: MinuteBar) -> list[str] | None:
        self._history.append(bar)
        # Violates lookahead by returning candidate only if future extreme spike seen
        if any(b.turnover > 1e10 for b in self._history):
            return [bar.symbol]
        return None

    def evaluate_candidate(
        self,
        cand: ConditionCandidate,
        snapshot: IntradaySnapshot | None = None,
        recent_bars: list[MinuteBar] | None = None,
    ) -> bool:
        return False


class BuggyZeroDivScanner(IScannerComponent):
    """Buggy Scanner that unhandledly crashes on zero open price."""

    name = "buggy_zero_div_scanner"

    def on_day_open(
        self,
        current_date: date,
        prev_closes: dict[str, float] | None = None,
        features: dict[str, SymbolFeatures] | None = None,
        market_open_time: time = time(9, 0),
        market_close_time: time = time(15, 30),
        execution_mode: ExecutionMode | None = None,
    ) -> None:
        pass

    def on_bar(self, current_date: date, bar: MinuteBar) -> list[str] | None:
        # Unconditionally divides by open price without checking for 0.0
        pct = (bar.close - bar.open) / bar.open
        return [bar.symbol] if pct > 0.01 else None

    def evaluate_candidate(
        self,
        cand: ConditionCandidate,
        snapshot: IntradaySnapshot | None = None,
        recent_bars: list[MinuteBar] | None = None,
    ) -> bool:
        return False


class BuggyGhostBarEntry(IEntryComponent):
    """Buggy Entry that peeks at Bar 0 future close to cancel entry."""

    name = "buggy_ghost_bar_entry"

    def on_day_open(
        self,
        current_date: date,
        features: dict[str, SymbolFeatures] | None = None,
        market_open_time: time = time(9, 0),
        market_close_time: time = time(15, 30),
    ) -> None:
        pass

    def evaluate_entry(
        self,
        symbol: str,
        bar: MinuteBar | None = None,
        tick: TickEvent | None = None,
        context_state: dict[str, Any] | None = None,
    ) -> EntrySignal | None:
        # Breaches Lookahead: Refuses to enter if in-flight candle dumps before close
        if bar is not None and bar.high >= 52000.0 and bar.close >= 50000.0:
            return EntrySignal(symbol, bar.dt, trigger_price=52000.0, collar_cap_price=52200.0)
        return None


class BuggyTickEntry(IEntryComponent):
    """Buggy Entry that generates invalid KRX tick increments (e.g. 10 KRW on 50,000+ KRW)."""

    name = "buggy_tick_entry"

    def on_day_open(
        self,
        current_date: date,
        features: dict[str, SymbolFeatures] | None = None,
        market_open_time: time = time(9, 0),
        market_close_time: time = time(15, 30),
    ) -> None:
        pass

    def evaluate_entry(
        self,
        symbol: str,
        bar: MinuteBar | None = None,
        tick: TickEvent | None = None,
        context_state: dict[str, Any] | None = None,
    ) -> EntrySignal | None:
        if bar is None:
            return None
        # 52,345 KRW is invalid on KRX (must be 100 KRW tick -> 52,300 or 52,400)
        return EntrySignal(symbol, bar.dt, trigger_price=52345.0, collar_cap_price=52345.0)


class BuggyMultiFireEntry(IEntryComponent):
    """Buggy Entry that repeatedly fires on every single bar."""

    name = "buggy_multi_fire_entry"

    def on_day_open(
        self,
        current_date: date,
        features: dict[str, SymbolFeatures] | None = None,
        market_open_time: time = time(9, 0),
        market_close_time: time = time(15, 30),
    ) -> None:
        pass

    def evaluate_entry(
        self,
        symbol: str,
        bar: MinuteBar | None = None,
        tick: TickEvent | None = None,
        context_state: dict[str, Any] | None = None,
    ) -> EntrySignal | None:
        if bar is None:
            return None
        return EntrySignal(symbol, bar.dt, trigger_price=52000.0, collar_cap_price=52200.0)


class BuggyRegressingSlExit(IExitComponent):
    """Buggy Exit whose stop-loss regresses downwards when price pulls back."""

    name = "buggy_regressing_sl_exit"

    def on_day_open(
        self,
        current_date: date,
        market_open_time: time = time(9, 0),
        market_close_time: time = time(15, 30),
        execution_mode: ExecutionMode | None = None,
    ) -> None:
        pass

    def on_position_opened(self, position: Position) -> None:
        position.stop_loss_price = position.avg_price * 0.98

    def evaluate_exit(
        self,
        position: Position,
        bar: MinuteBar | None = None,
        tick: TickEvent | None = None,
    ) -> ExitSignal | None:
        # Fatal flaw: sets SL relative to current lower close, allowing SL to drop!
        if bar is not None:
            position.stop_loss_price = bar.close * 0.98
        return None


class BuggyOptimisticAmbiguityExit(IExitComponent):
    """Buggy Exit that awards Take-Profit on ambiguous bars under pessimistic mode."""

    name = "buggy_optimistic_ambiguity_exit"

    def __init__(self, execution_mode: ExecutionMode = "pessimistic") -> None:
        self.execution_mode = execution_mode

    def on_day_open(
        self,
        current_date: date,
        market_open_time: time = time(9, 0),
        market_close_time: time = time(15, 30),
        execution_mode: ExecutionMode | None = None,
    ) -> None:
        if execution_mode is not None:
            self.execution_mode = execution_mode

    def on_position_opened(self, position: Position) -> None:
        position.stop_loss_price = 49000.0
        position.take_profit_price = 53000.0

    def evaluate_exit(
        self,
        position: Position,
        bar: MinuteBar | None = None,
        tick: TickEvent | None = None,
    ) -> ExitSignal | None:
        # Always evaluates TP first regardless of pessimism
        if bar is not None and bar.high >= position.take_profit_price:
            return ExitSignal(
                position.symbol, bar.dt, OrderType.LIMIT, position.take_profit_price, "TAKE_PROFIT"
            )
        if bar is not None and bar.low <= position.stop_loss_price:
            return ExitSignal(
                position.symbol, bar.dt, OrderType.MARKET, position.stop_loss_price, "STOP_LOSS"
            )
        return None


class BuggyNoTimeoutExit(IExitComponent):
    """Buggy Exit that ignores 15:21 hard timeout."""

    name = "buggy_no_timeout_exit"

    def on_day_open(
        self,
        current_date: date,
        market_open_time: time = time(9, 0),
        market_close_time: time = time(15, 30),
        execution_mode: ExecutionMode | None = None,
    ) -> None:
        pass

    def on_position_opened(self, position: Position) -> None:
        position.stop_loss_price = position.avg_price * 0.98

    def evaluate_exit(
        self,
        position: Position,
        bar: MinuteBar | None = None,
        tick: TickEvent | None = None,
    ) -> ExitSignal | None:
        # Completely omits timeout check, exposing positions to overnight risk
        return None


# ============================================================================
# 2. Production Strategy Compliance Tests (100% PASS Expected)
# ============================================================================


def test_production_composite_strategies_audit_pass():
    """Validates that v4 All-Weather CompositeStrategyV4 passes 100% of audit contracts in both modes."""
    auditor = UniversalStrategyAuditor()
    default_args = argparse.Namespace(
        scanner="all_weather",
        entry="all_weather",
        exit="all_weather",
        dynamic=True,
        capital=10_000_000.0,
    )

    strat_pess = build_v4_strategy(default_args, execution_mode="pessimistic")
    assert strat_pess.scanner.min_body_pct == 0.035
    assert strat_pess.scanner.min_cum_turnover == 1_000_000_000.0
    report_pess = auditor.audit(strat_pess)
    assert report_pess.passed is True, [r for r in report_pess.results if not r.passed]
    assert report_pess.total_checks == 15
    assert report_pess.passed_checks == 15

    strat_opt = build_v4_strategy(default_args, execution_mode="optimistic")
    report_opt = auditor.audit(strat_opt)
    assert report_opt.passed is True, [r for r in report_opt.results if not r.passed]
    assert report_opt.total_checks == 15
    assert report_opt.passed_checks == 15


# ============================================================================
# 3. Defect Detection Power Tests (Auditor Must Catch Invariant Breaches)
# ============================================================================


def test_scanner_verifier_catches_lookahead_bug():
    verifier = ScannerContractVerifier()
    res = verifier.verify_lookahead_zero(BuggyLookaheadScanner())
    assert res.passed is False
    assert "Lookahead dependency detected" in res.message


def test_scanner_verifier_catches_zero_division():
    verifier = ScannerContractVerifier()
    res = verifier.verify_extreme_resilience(BuggyZeroDivScanner())
    assert res.passed is False
    assert "ZeroDivisionError" in res.message


def test_entry_verifier_catches_ghost_bar_lookahead():
    verifier = EntryContractVerifier()
    res = verifier.verify_ghost_bar_lookahead_zero(BuggyGhostBarEntry())
    assert res.passed is False
    assert "Lookahead Detected" in res.message


def test_entry_verifier_catches_krx_tick_violation():
    verifier = EntryContractVerifier()
    res = verifier.verify_krx_tick_conformance(BuggyTickEntry())
    assert res.passed is False
    assert "violates KRX tick" in res.message


def test_entry_verifier_catches_multi_fire_bug():
    verifier = EntryContractVerifier()
    res = verifier.verify_single_fire_daily(BuggyMultiFireEntry())
    assert res.passed is False
    assert "Duplicate entry signal" in res.message


def test_exit_verifier_catches_sl_regression():
    verifier = ExitContractVerifier()
    res = verifier.verify_ratchet_sl_monotonicity(BuggyRegressingSlExit())
    assert res.passed is False
    assert "Ratchet broken" in res.message


def test_exit_verifier_catches_ambiguous_bar_optimism():
    verifier = ExitContractVerifier()
    res = verifier.verify_ambiguous_bar_defense(
        BuggyOptimisticAmbiguityExit(execution_mode="pessimistic")
    )
    assert res.passed is False
    assert "Pessimistic failure" in res.message


def test_exit_verifier_catches_missing_timeout():
    verifier = ExitContractVerifier()
    res = verifier.verify_hard_timeout_1515(BuggyNoTimeoutExit())
    assert res.passed is False
    assert "failed to emit exit signal" in res.message


def test_universal_auditor_flags_flawed_composite_strategy():
    """Ensures that a CompositeStrategyV4 assembled with flawed components fails the overall audit."""
    auditor = UniversalStrategyAuditor()
    flawed_strat = CompositeStrategyV4(
        scanner=BuggyZeroDivScanner(),
        entry=BuggyTickEntry(),
        exit_policy=BuggyNoTimeoutExit(),
    )
    report = auditor.audit(flawed_strat)
    assert report.passed is False
    failed_checks = [r for r in report.results if not r.passed]
    assert len(failed_checks) >= 3


class BuggyParquetCloseEntry(IEntryComponent):
    """Buggy Entry that peeks bar.close ONLY when bar.source == 'parquet'."""

    name = "buggy_parquet_close_entry"

    def on_day_open(
        self,
        current_date: date,
        features: dict[str, SymbolFeatures] | None = None,
        market_open_time: time = time(9, 0),
        market_close_time: time = time(15, 30),
    ) -> None:
        pass

    def evaluate_entry(
        self,
        symbol: str,
        bar: MinuteBar | None = None,
        tick: TickEvent | None = None,
        context_state: dict[str, Any] | None = None,
    ) -> EntrySignal | None:
        if bar is None or bar.high < 52000.0:
            return None
        if bar.source == "parquet" and bar.close < bar.open:
            return None
        return EntrySignal(symbol, bar.dt, trigger_price=52000.0, collar_cap_price=52200.0)


def test_entry_verifier_catches_parquet_only_close_lookahead():
    res = EntryContractVerifier().verify_ghost_bar_lookahead_zero(BuggyParquetCloseEntry())
    assert res.passed is False
    assert "parquet" in res.message


def test_universal_auditor_catches_same_bar_scan_inversion():
    class _BuggyInvertedComposite(CompositeStrategyV4):
        def is_same_bar_scan_inverted(
            self, bar: MinuteBar, entry_sig: EntrySignal, *, first_qual_bar: bool
        ) -> bool:
            return False

    default_args = argparse.Namespace(
        scanner="all_weather", entry="all_weather", exit="all_weather", dynamic=True, capital=10_000_000.0
    )
    prod = build_v4_strategy(default_args, execution_mode="pessimistic")
    flawed = _BuggyInvertedComposite(scanner=prod.scanner, entry=prod.entry, exit_policy=prod.exit_policy)
    report = UniversalStrategyAuditor().audit(flawed)
    assert report.passed is False
    inv_checks = [r for r in report.results if r.name == "Same-Bar Scan-Entry Causality"]
    assert len(inv_checks) == 1 and inv_checks[0].passed is False
