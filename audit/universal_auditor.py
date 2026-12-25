"""
Universal Strategy Auditor & Contract Suite for Korea Market v4.
Dispatches to `OvernightStrategyVerifier` or `IntradayStrategyVerifier` by strategy mode.
"""

from __future__ import annotations

from dataclasses import dataclass, field

from rich.table import Table

from audit.intraday_verifier import IntradayStrategyVerifier
from audit.krx_nxt_panic_verifier import KrxOpenPanicVerifier, NxtPmPanicVerifier
from audit.open_panic_verifier import OpenPanicStrategyVerifier
from audit.overnight_verifier import ContractCheckResult, OvernightStrategyVerifier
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

    def audit(self, strategy: CompositeStrategyV4) -> AuditReport:
        """Executes contract verification suite on an assembled CompositeStrategyV4."""
        report = AuditReport(
            strategy_name=strategy.name,
            scanner_name=strategy.scanner.name,
            entry_name=strategy.entry.name,
            exit_name=strategy.exit_policy.name,
        )
        sid = getattr(strategy, "strategy_id", "")
        if sid == "open_panic_mr":
            report.results.extend(OpenPanicStrategyVerifier().run_all_checks(strategy))
            return report
        if sid == "krx_open_panic_mr":
            report.results.extend(KrxOpenPanicVerifier().run_all_checks(strategy))
            return report
        if sid == "nxt_pm_panic_mr":
            report.results.extend(NxtPmPanicVerifier().run_all_checks(strategy))
            return report
        if not getattr(strategy, "allow_overnight", False):
            report.results.extend(IntradayStrategyVerifier().run_all_checks(strategy))
            return report
        report.results.extend(OvernightStrategyVerifier().run_all_checks(strategy))
        return report
