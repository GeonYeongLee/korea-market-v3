"""Universal Strategy Contract Auditor (`v4.core` & `v4.engines.spot` aligned)."""
from __future__ import annotations

from dataclasses import dataclass, field
from datetime import date, datetime
from typing import List
from zoneinfo import ZoneInfo

from rich.table import Table

from audit._audit_context import _AuditContext
from audit.entry_verifier import EntryContractVerifier
from audit.exit_verifier import ExitContractVerifier
from audit.overnight_verifier import OvernightStrategyVerifier
from audit.scanner_verifier import ContractCheckResult, ScannerContractVerifier
from v4.core.models import MinuteBar, OrderEvent, OrderSide, OrderStatus
from v4.core.ports import SpotStrategyBlueprint
from v4.engines.spot import CompositeSpotStrategy

KST = ZoneInfo("Asia/Seoul")


@dataclass
class AuditReport:
    strategy_name: str
    scanner_name: str
    entry_name: str
    exit_name: str
    results: List[ContractCheckResult] = field(default_factory=list)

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
        table = Table(
            title=f"🛡️ Universal Strategy Contract Audit — {self.strategy_name}",
            show_header=True,
            header_style="bold magenta",
            border_style="dim",
        )
        table.add_column("Layer", style="cyan", no_wrap=True)
        table.add_column("Invariant Check", style="bold")
        table.add_column("Status", justify="center", no_wrap=True)
        table.add_column("Verification Details", style="dim")

        for r in self.results:
            status_str = "[bold green]PASS[/bold green]" if r.passed else "[bold red]FAIL[/bold red]"
            table.add_row(r.category, r.name, status_str, r.message)
        return table


class UniversalStrategyAuditor:
    """Comprehensive automated auditor guaranteeing 100% contract compliance."""

    def __init__(self) -> None:
        self.scanner_verifier = ScannerContractVerifier()
        self.entry_verifier = EntryContractVerifier()
        self.exit_verifier = ExitContractVerifier()

    def _audit_orchestration_lifecycle(self, strategy: CompositeSpotStrategy) -> List[ContractCheckResult]:
        results: List[ContractCheckResult] = []
        d = date(2024, 10, 21)
        ctx = _AuditContext(initial_capital=10_000_000.0)
        ctx.register_event_listener(lambda ev: strategy.on_order_event(ctx, ev))

        strategy.reset_for_audit()
        strategy.on_day_open(ctx, d, prev_closes={"005930": 49000.0, "000660": 147000.0})
        strategy.max_daily_positions = 1
        strategy.current_slot_notional = strategy.total_capital
        if hasattr(strategy.entry, "target_notional"):
            strategy.entry.target_notional = strategy.current_slot_notional

        bar1 = MinuteBar("005930", datetime(2024, 10, 21, 9, 2, tzinfo=KST), 50000.0, 53000.0, 49900.0, 52800.0, 10000, 500_000_000.0, cum_turnover=1_500_000_000.0)
        ctx.on_bar(bar1)
        strategy.on_bar(ctx, bar1)

        if strategy.daily_trade_count != 1:
            results.append(ContractCheckResult("Lifecycle", "Daily Slot Locking", False, f"Slot locking failed: daily_trade_count expected 1, got {strategy.daily_trade_count}"))
        else:
            bar2 = MinuteBar("000660", datetime(2024, 10, 21, 9, 3, tzinfo=KST), 150000.0, 160000.0, 149000.0, 158000.0, 10000, 500_000_000.0, cum_turnover=1_500_000_000.0)
            ctx.on_bar(bar2)
            strategy.on_bar(ctx, bar2)
            if ctx.get_position("000660") is not None:
                results.append(ContractCheckResult("Lifecycle", "Daily Slot Locking", False, "Slot lock breached: additional position opened despite max_daily_positions=1 limit."))
            else:
                results.append(ContractCheckResult("Lifecycle", "Daily Slot Locking", True, "Daily trade slot locked strictly at max limit; over-allocation prevented."))

        strategy.daily_trade_count = 1
        strategy.pending_ref_bars["REJ_SYM"] = {"open": 10000.0}
        rej_event = OrderEvent(
            order_id="ord_rej", symbol="REJ_SYM", side=OrderSide.BUY, status=OrderStatus.REJECTED,
            filled_price=0.0, filled_quantity=0, dt=datetime(2024, 10, 21, 9, 5, tzinfo=KST),
            message="ORDER_REJECTED", is_entry=True, reduce_only=False,
        )
        strategy.on_order_event(ctx, rej_event)

        if strategy.daily_trade_count == 0 and "REJ_SYM" not in strategy.pending_ref_bars:
            results.append(ContractCheckResult("Lifecycle", "Rejection Slot Rollback", True, "Daily trade count and pending ref_bar cleanly rolled back upon order rejection."))
        else:
            results.append(ContractCheckResult("Lifecycle", "Rejection Slot Rollback", False, f"Rollback failed: daily_count={strategy.daily_trade_count}"))

        pos1 = ctx.get_position("005930")
        if pos1 and "ref_bar" in pos1.metadata and pos1.metadata["ref_bar"]["open"] == 50000.0:
            results.append(ContractCheckResult("Lifecycle", "Reference Bar Preservation", True, "Entry Bar 0 OHLC successfully preserved in position metadata for Phase 2 dynamic exit."))
        else:
            results.append(ContractCheckResult("Lifecycle", "Reference Bar Preservation", False, "Entry Bar 0 reference data missing or corrupted in position metadata."))
        return results

    def audit(self, strategy: CompositeSpotStrategy | SpotStrategyBlueprint) -> AuditReport:
        comp = CompositeSpotStrategy.from_blueprint(strategy) if isinstance(strategy, SpotStrategyBlueprint) else strategy
        report = AuditReport(
            strategy_name=comp.name,
            scanner_name=comp.scanner.name,
            entry_name=comp.entry.name,
            exit_name=comp.exit_policy.name,
        )
        if getattr(comp, "allow_overnight", False):
            report.results.extend(OvernightStrategyVerifier().run_all_checks(comp))
            return report

        report.results.extend(self.scanner_verifier.run_all_checks(comp.scanner))
        report.results.extend(self.entry_verifier.run_all_checks(comp.entry))
        report.results.extend(self.exit_verifier.run_all_checks(comp.exit_policy))
        report.results.extend(self._audit_orchestration_lifecycle(comp))
        return report
