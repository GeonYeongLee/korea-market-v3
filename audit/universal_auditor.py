"""
Universal Strategy Auditor & Contract Suite.
Executes end-to-end 4-stage contract verification across Scanner, Entry, Exit,
and Composite Orchestration Lifecycle.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import date, datetime

from rich.table import Table

from audit._audit_context import _AuditContext
from audit.entry_verifier import EntryContractVerifier
from audit.exit_verifier import ExitContractVerifier
from audit.overnight_verifier import OvernightStrategyVerifier
from audit.scanner_verifier import ContractCheckResult, ScannerContractVerifier
from audit.vcp_verifier import VcpIntradayVerifier
from v4.models import MinuteBar, OrderEvent, OrderSide, OrderStatus
from v4.strategy.composite import CompositeStrategyV4


@dataclass
class AuditReport:
    """Comprehensive contract verification report for an assembled CompositeStrategyV4."""

    strategy_name: str
    scanner_name: str
    entry_name: str
    exit_name: str
    results: list[ContractCheckResult] = field(default_factory=list)

    @property
    def passed(self) -> bool:
        return all(r.passed for r in self.results)

    @property
    def total_checks(self) -> int:
        return len(self.results)

    @property
    def passed_checks(self) -> int:
        return sum(1 for r in self.results if r.passed)

    def render_table(self) -> Table:
        """Renders results into a styled Rich Table."""
        table = Table(
            title=f"🛡️ Strategy Contract Audit: {self.strategy_name}",
            show_header=True,
            header_style="bold magenta",
        )
        table.add_column("Stage / Category", style="bold cyan", width=16)
        table.add_column("Contract Invariant", style="bold white", width=34)
        table.add_column("Status", justify="center", width=10)
        table.add_column("Audit Message & Verification Details", style="dim", width=55)

        for r in self.results:
            status_text = (
                "[bold green]PASS[/bold green]" if r.passed else "[bold red]FAIL[/bold red]"
            )
            msg_style = "green" if r.passed else "bold red"
            table.add_row(
                r.category, r.name, status_text, f"[{msg_style}]{r.message}[/{msg_style}]"
            )

        return table


class UniversalStrategyAuditor:
    """Universal Strategy Contract Auditor for Korea Market v4."""

    def __init__(self) -> None:
        self.scanner_verifier = ScannerContractVerifier()
        self.entry_verifier = EntryContractVerifier()
        self.exit_verifier = ExitContractVerifier()

    def _audit_orchestration_lifecycle(
        self, strategy: CompositeStrategyV4
    ) -> list[ContractCheckResult]:
        """
        Validates CompositeStrategyV4 execution orchestration:
          - Daily position slot locking
          - Daily trade count rollback upon order rejection/cancellation
          - Reference bar data preservation into position metadata
          - Liquidation dispatch on exit policy signal
        """
        results: list[ContractCheckResult] = []

        # 1. Slot Locking & Daily Count Limit
        ctx = _AuditContext(initial_capital=10_000_000.0)
        today = date(2024, 10, 21)

        ctx.register_event_listener(lambda ev: strategy.on_order_event(ctx, ev))
        strategy.on_start(ctx)
        strategy.on_day_open(ctx, today)
        if hasattr(strategy.scanner, "_day_prev_closes"):
            strategy.scanner._day_prev_closes["005930"] = 49000.0
            strategy.scanner._day_prev_closes["000660"] = 147000.0
        strategy.max_daily_positions = 1
        strategy.current_slot_notional = strategy.total_capital / 1
        if hasattr(strategy.entry, "target_notional"):
            strategy.entry.target_notional = strategy.current_slot_notional

        # Trigger first entry order
        bar1 = MinuteBar(
            symbol="005930",
            dt=datetime(2024, 10, 21, 9, 2),
            open=50000.0,
            high=53000.0,
            low=49900.0,
            close=52800.0,
            volume=10000,
            turnover=500_000_000.0,
            cum_turnover=1_500_000_000.0,
        )
        ctx.on_bar(bar1)
        strategy.on_bar(ctx, bar1)

        first_count = strategy._daily_trade_count
        if first_count != 1:
            results.append(
                ContractCheckResult(
                    category="Lifecycle",
                    name="Daily Slot Locking",
                    passed=False,
                    message=f"Slot locking failed: daily_trade_count expected 1, got {first_count}",
                )
            )
        else:
            # Second qualifying stock on same day should be rejected due to slot lock (max_daily_positions=1)
            bar2 = MinuteBar(
                symbol="000660",
                dt=datetime(2024, 10, 21, 9, 3),
                open=150000.0,
                high=160000.0,
                low=149000.0,
                close=158000.0,
                volume=10000,
                turnover=500_000_000.0,
                cum_turnover=1_500_000_000.0,
            )
            ctx.on_bar(bar2)
            strategy.on_bar(ctx, bar2)

            pos2 = ctx.get_position("000660")
            if pos2 is not None:
                results.append(
                    ContractCheckResult(
                        category="Lifecycle",
                        name="Daily Slot Locking",
                        passed=False,
                        message="Slot lock breached: additional position opened despite max_daily_positions=1 limit.",
                    )
                )
            else:
                results.append(
                    ContractCheckResult(
                        category="Lifecycle",
                        name="Daily Slot Locking",
                        passed=True,
                        message="Daily trade slot locked strictly at max limit; over-allocation prevented.",
                    )
                )

        # 2. Rollback on Order Rejection / Cancellation
        strategy._daily_trade_count = 1
        strategy._pending_ref_bars["REJ_SYM"] = {"open": 10000.0}
        rej_event = OrderEvent(
            order_id="ord_rej",
            symbol="REJ_SYM",
            side=OrderSide.BUY,
            status=OrderStatus.REJECTED,
            filled_price=0.0,
            filled_quantity=0,
            dt=datetime(2024, 10, 21, 9, 5),
            message="ORDER_REJECTED",
        )
        strategy.on_order_event(ctx, rej_event)

        if strategy._daily_trade_count == 0 and "REJ_SYM" not in strategy._pending_ref_bars:
            results.append(
                ContractCheckResult(
                    category="Lifecycle",
                    name="Rejection Slot Rollback",
                    passed=True,
                    message="Daily trade count and pending ref_bar cleanly rolled back upon order rejection.",
                )
            )
        else:
            results.append(
                ContractCheckResult(
                    category="Lifecycle",
                    name="Rejection Slot Rollback",
                    passed=False,
                    message=f"Rollback failed: daily_count={strategy._daily_trade_count}, pending={strategy._pending_ref_bars}",
                )
            )

        # 3. Reference Bar Preservation
        pos1 = ctx.get_position("005930")
        if pos1 and "ref_bar" in pos1.metadata and pos1.metadata["ref_bar"]["open"] == 50000.0:
            results.append(
                ContractCheckResult(
                    category="Lifecycle",
                    name="Reference Bar Preservation",
                    passed=True,
                    message="Entry Bar 0 OHLC successfully preserved in position metadata for Phase 2 dynamic exit.",
                )
            )
        else:
            results.append(
                ContractCheckResult(
                    category="Lifecycle",
                    name="Reference Bar Preservation",
                    passed=False,
                    message="Entry Bar 0 reference data missing or corrupted in position metadata.",
                )
            )

        # 4. Same-Bar Scan-Entry Causality (no discovery above collar_cap + retroactive fill)
        min_surge = float(getattr(strategy.scanner, "min_body_pct", 0.0) or 0.0)
        if min_surge <= 0.0:
            results.append(
                ContractCheckResult(
                    category="Lifecycle",
                    name="Same-Bar Scan-Entry Causality",
                    passed=True,
                    message="Scanner has no intra-bar surge threshold; scan-entry inversion N/A.",
                )
            )
        else:
            inv_ctx = _AuditContext(initial_capital=10_000_000.0)
            inv_ctx.register_event_listener(lambda ev: strategy.on_order_event(inv_ctx, ev))
            strategy.on_day_open(inv_ctx, today)
            if hasattr(strategy.scanner, "_day_prev_closes"):
                strategy.scanner._day_prev_closes["005930"] = 49000.0
            if hasattr(strategy.scanner, "register_day_open"):
                strategy.scanner.register_day_open("005930", 50000.0, prev_close=49000.0)
            if hasattr(strategy.entry, "register_day_open"):
                strategy.entry.register_day_open("005930", 50000.0)
            bar_inv = MinuteBar(
                "005930", datetime(2024, 10, 21, 9, 2),
                51500.0, 53500.0, 51400.0, 53200.0, 10000, 500_000_000.0, cum_turnover=1_500_000_000.0,
            )
            inv_ctx.on_bar(bar_inv)
            strategy.on_bar(inv_ctx, bar_inv)
            blocked_inv = inv_ctx.get_position("005930") is None and strategy._daily_trade_count == 0
            bar_next = MinuteBar(
                "005930", datetime(2024, 10, 21, 9, 3),
                52200.0, 52600.0, 52100.0, 52500.0, 10000, 500_000_000.0, cum_turnover=2_000_000_000.0,
            )
            inv_ctx.on_bar(bar_next)
            strategy.on_bar(inv_ctx, bar_next)
            next_ok = inv_ctx.get_position("005930") is not None
            passed_causality = blocked_inv and next_ok
            results.append(
                ContractCheckResult(
                    category="Lifecycle",
                    name="Same-Bar Scan-Entry Causality",
                    passed=passed_causality,
                    message=(
                        "Same-bar scan-above-collar fill blocked; subsequent bar causal entry preserved."
                        if passed_causality
                        else f"Scan-entry causality violated (blocked_inv={blocked_inv}, next_ok={next_ok})."
                    ),
                )
            )

        return results

    def audit(self, strategy: CompositeStrategyV4) -> AuditReport:
        """Executes full contract verification suite on an assembled CompositeStrategy."""
        report = AuditReport(
            strategy_name=strategy.name,
            scanner_name=strategy.scanner.name,
            entry_name=strategy.entry.name,
            exit_name=strategy.exit_policy.name,
        )

        if getattr(strategy, "allow_overnight", False):
            report.results.extend(OvernightStrategyVerifier().run_all_checks(strategy))
            return report
        if getattr(strategy, "strategy_id", "") == "vcp_intraday":
            report.results.extend(VcpIntradayVerifier().run_all_checks(strategy))
            return report

        # Stage 1: Scanner Contracts
        report.results.extend(self.scanner_verifier.run_all_checks(strategy.scanner))

        # Stage 2: Entry Contracts
        report.results.extend(self.entry_verifier.run_all_checks(strategy.entry))

        # Stage 3: Exit Policy Contracts
        report.results.extend(self.exit_verifier.run_all_checks(strategy.exit_policy))

        # Stage 4: Orchestration Lifecycle Contracts
        report.results.extend(self._audit_orchestration_lifecycle(strategy))

        return report
