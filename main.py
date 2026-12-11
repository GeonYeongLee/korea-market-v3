"""
Korea Market v4: Unified Modular Systematic Trading Platform.
CLI Entry point for pure 1-minute bar backtesting, contract verification audit, live trading, and data packing.
"""
from __future__ import annotations

import os
import sys

# Ensure UTF-8 output on Windows console
if sys.platform == "win32":
    try:
        sys.stdout.reconfigure(encoding="utf-8")
        sys.stderr.reconfigure(encoding="utf-8")
    except Exception:
        pass

import argparse

from rich.console import Console
from rich.panel import Panel

from audit.universal_auditor import UniversalStrategyAuditor
from core.logging import setup_logger

console = Console()
logger = setup_logger()


def cmd_backtest(args: argparse.Namespace) -> None:
    """Runs unified v4 deterministic backtest with rich metrics & CSV export."""
    from v4.app.cli_spot import cmd_v4_backtest

    cmd_v4_backtest(args, console=console)


def cmd_audit(args: argparse.Namespace) -> None:
    """Runs Universal Strategy Contract Verification Suite on assembled v4 strategy."""
    from v4.app.cli_spot import build_spot_strategies, resolve_spot_strategy_name

    profile_name = resolve_spot_strategy_name(args)
    strategies = build_spot_strategies(args, execution_mode=args.ambiguity_mode)
    auditor = UniversalStrategyAuditor()

    all_passed = True
    for strategy in strategies:
        console.print(Panel(
            f"[bold cyan]Universal Strategy Contract Suite (v4)[/bold cyan]\n"
            f"• Profile         : [bold white]{profile_name}[/bold white] -> [yellow]{strategy.name}[/yellow]\n"
            f"• Ambiguity Mode  : [yellow]{args.ambiguity_mode}[/yellow]\n"
            f"• North Star Goal : [bold green]0% Simulation-to-Live Discrepancy[/bold green]",
            title="[bold magenta]🛡️ Initializing Strategy Contract Audit[/bold magenta]",
            expand=False,
        ))
        report = auditor.audit(strategy)
        console.print("")
        console.print(report.render_table())
        console.print("")
        if not report.passed:
            all_passed = False
            failed_count = report.total_checks - report.passed_checks
            console.print(Panel(
                f"[bold red]❌ AUDIT FAILED ({failed_count} Violations)[/bold red]\n치명적 불변 계약 위반 발견.",
                title="[bold red]🚨 Audit Rejected[/bold red]",
                expand=False,
            ))
        else:
            console.print(Panel(
                f"[bold green]✅ ALL CONTRACTS PASSED ({report.passed_checks}/{report.total_checks})[/bold green]\n"
                f"Lookahead 0%, KRX 호가 규격 등 실전 배포 계약을 100% 충족하였습니다.",
                title="[bold green]🏆 Audit Approved[/bold green]",
                expand=False,
            ))

    sys.exit(0 if all_passed else 1)


def cmd_review_failures() -> None:
    """Prints the Failure & Lessons checklist for quick review."""
    path = os.path.join(os.path.dirname(__file__), "docs", "00_FAILURES_AND_LESSONS.md")
    if os.path.exists(path):
        with open(path, encoding="utf-8") as f:
            console.print(f.read())
    else:
        console.print("[red]docs/00_FAILURES_AND_LESSONS.md not found![/red]")


def cmd_live(args: argparse.Namespace) -> None:
    """Runs unified v4 live real cash trading on KIS REAL (requires --yes)."""
    if not args.yes:
        console.print(Panel(
            "[bold red]🚨 Safety Guard: Live real cash trading requires the '--yes' confirmation flag.[/bold red]\n"
            "Execution aborted to prevent accidental real-money orders.\n\n"
            "To confirm live real trading, run:\n"
            "  [bold yellow]python main.py live --yes[/bold yellow]",
            title="[bold red]Live Trading Refused[/bold red]",
            border_style="red",
        ))
        sys.exit(1)

    from v4.app.live_spot import cmd_v4_live

    cmd_v4_live(args, console=console)


def cmd_check_live(args: argparse.Namespace) -> None:
    """Runs pre-flight readiness checks."""
    from v4.app.preflight import run_spot_preflight
    all_passed = run_spot_preflight(args, console=console)
    sys.exit(0 if all_passed else 1)


def cmd_nq_backtest(args: argparse.Namespace) -> None:
    from v4.app.cli_futures import cmd_nq_backtest as _run
    _run(args, console=console)


def cmd_nq_audit() -> None:
    from v4.app.cli_futures import cmd_nq_audit as _run
    _run(console=console)


def cmd_nq_check_live(args: argparse.Namespace) -> None:
    from v4.app.cli_futures import cmd_nq_check_live as _run
    _run(args)


def cmd_nq_live(args: argparse.Namespace) -> None:
    from v4.app.cli_futures import cmd_nq_live as _run
    _run(args, console=console)


def main() -> None:
    parser = argparse.ArgumentParser(description="Korea Market v4 Systematic Trading CLI")
    subparsers = parser.add_subparsers(dest="command", help="Command to execute")

    # backtest
    bt_parser = subparsers.add_parser("backtest", help="Run unified v4 deterministic pure 1-minute bar backtest")
    bt_parser.add_argument("--strategy", choices=["all_weather", "anchor_overnight", "combined"], default=None, help="Strategy profile")
    bt_parser.add_argument("--scanner", default="all_weather", help="Scanner module name")
    bt_parser.add_argument("--entry", default="all_weather", help="Entry module name")
    bt_parser.add_argument("--exit", default="all_weather", help="Exit module name")
    bt_parser.add_argument("--start", default="2026-01-02", help="Start date (YYYY-MM-DD or YYYYMMDD, default: 2026-01-02)")
    bt_parser.add_argument("--end", default="2026-11-02", help="End date (YYYY-MM-DD or YYYYMMDD, default: 2026-11-02)")
    bt_parser.add_argument("--capital", type=float, default=10_000_000.0, help="Initial capital in KRW (default: 10,000,000)")
    bt_parser.add_argument("--mode", choices=["pessimistic", "optimistic", "dual"], default="pessimistic", help="Ambiguity mode (default: pessimistic)")
    bt_parser.add_argument("--slots", type=int, default=None, help="Fixed daily slots (overrides dynamic slots)")
    bt_parser.add_argument("--data-dir", default=None, help="Custom path to daily 1-min parquet data directory")
    bt_parser.add_argument("--min-gap", type=float, default=0.00, help="Min morning gap (default: 0.00 = 0.0%%)")
    bt_parser.add_argument("--max-gap", type=float, default=None, help="Max morning gap override (default: strategy default)")
    bt_parser.add_argument("--max-mae", type=float, default=None, help="Max pre-breakout drop override (default: strategy default)")
    bt_parser.add_argument("--export-csv", default=None, help="Custom output path for trade details CSV")
    bt_parser.add_argument("--dynamic", dest="dynamic", action="store_true", default=True, help="Adaptive variables (default: True)")
    bt_parser.add_argument("--fixed", dest="dynamic", action="store_false", help="Fixed fallback constants")
    bt_parser.add_argument("--no-export", action="store_true", help="Disable automatic CSV export")
    bt_parser.add_argument("--audit-log", action="store_true", default=False, help="Emit structured JSONL audit log for reconciliation")
    bt_parser.add_argument("--strict-v3-parity", action="store_true", default=False, help="Pin 09:01~09:15 schedule & skip Bar0 SL for cross-validation")

    # audit
    audit_parser = subparsers.add_parser("audit", help="Run Universal Strategy Contract Suite audit (v4)")
    audit_parser.add_argument("--strategy", choices=["all_weather", "anchor_overnight", "combined"], default=None, help="Strategy profile")
    audit_parser.add_argument("--scanner", default="all_weather", help="Scanner module name (default: all_weather)")
    audit_parser.add_argument("--entry", default="all_weather", help="Entry module name (default: all_weather)")
    audit_parser.add_argument("--exit", default="all_weather", help="Exit module name (default: all_weather)")
    audit_parser.add_argument(
        "--ambiguity-mode",
        choices=["pessimistic", "optimistic"],
        default="pessimistic",
        help="Ambiguity mode to test",
    )

    # review-failures
    subparsers.add_parser("review-failures", help="Show past issues and failure checklist")

    # live
    live_parser = subparsers.add_parser("live", help="Run unified v4 live cash trading on KIS REAL (requires --yes)")
    live_parser.add_argument("--yes", action="store_true", help="Confirm real cash execution safety gate")
    live_parser.add_argument("--strategy", choices=["all_weather", "anchor_overnight", "combined"], default=None, help="Strategy profile")
    live_parser.add_argument("--scanner", default="all_weather", help="Scanner module name")
    live_parser.add_argument("--entry", default="all_weather", help="Entry module name")
    live_parser.add_argument("--exit", default="all_weather", help="Exit module name")
    live_parser.add_argument("--capital", type=float, default=10_000_000.0, help="Initial capital in KRW")
    live_parser.add_argument("--nowait", action="store_true", help="Skip waiting for 09:00 market open")
    live_parser.add_argument("--v4", action="store_true", help="(Deprecated no-op) Unified v4 engine is now always default")
    live_parser.add_argument("--dry-run", action="store_true", help="Run pre-market sync only without starting event loop")
    live_parser.add_argument("--poll-interval", type=float, default=0.0, help="Minimum condition poll cycle seconds (0 = auto from KIS API TPS)")
    live_parser.add_argument("--account", default=None, help="Named account profile ID from accounts.toml")
    live_parser.add_argument("--accounts-config", default=None, help="Path to accounts.toml")
    live_parser.add_argument("--env", choices=["vts", "real"], default=None, help="Legacy KIS environment override")

    # check-live
    check_parser = subparsers.add_parser("check-live", help="Run pre-flight live readiness checks")
    check_parser.add_argument("--env", choices=["vts", "real"], default=None, help="Environment to check (vts/real)")
    check_parser.add_argument("--account", default=None, help="Named account profile ID from accounts.toml")
    check_parser.add_argument("--accounts-config", default=None, help="Path to accounts.toml")
    check_parser.add_argument("--skip-ws", action="store_true", help="Skip WebSocket connectivity handshake")
    check_parser.add_argument("--probe-order", action="store_true", help="Optional guarded live order probe")
    check_parser.add_argument("--yes", action="store_true", help="Explicit confirmation for guarded probes")

    # pack-data
    pack_parser = subparsers.add_parser("pack-data", help="Pack daily per-symbol parquets into single-file presorted caches")
    pack_parser.add_argument("--start", default=None, help="Start date (YYYY-MM-DD or YYYYMMDD)")
    pack_parser.add_argument("--end", default=None, help="End date (YYYY-MM-DD or YYYYMMDD)")
    pack_parser.add_argument("--data-dir", default=None, help="Dataset directory path")
    pack_parser.add_argument("--overwrite", action="store_true", help="Overwrite existing packed files")

    # nq-backtest
    nq_bt = subparsers.add_parser("nq-backtest", help="Run NQ Dual-Core / Quad-Alpha V1 causal 1-minute backtest")
    nq_bt.add_argument("--profile", choices=["dual_core", "quad_alpha"], default="dual_core", help="Engine profile (default: dual_core)")
    nq_bt.add_argument("--risk-scale", type=float, default=1.0, help="Risk scaling multiplier e.g. 0.5 for conservative live ramp-up")
    nq_bt.add_argument("--start-year", type=int, default=2018, help="Start year (default: 2018)")
    nq_bt.add_argument("--end-year", type=int, default=2023, help="End year (default: 2023)")
    nq_bt.add_argument("--capital", type=float, default=50_000.0, help="Initial capital USD (default: 50000)")
    nq_bt.add_argument("--mode", choices=["pessimistic", "optimistic", "dual"], default="dual", help="Ambiguity mode")
    nq_bt.add_argument("--slip-mult", type=float, default=1.0, help="Slippage multiplier for stress testing (default: 1.0)")
    nq_bt.add_argument("--mnq-only", action="store_true", help="Force MNQ-only sizing (no NQ hybrid)")
    nq_bt.add_argument("--moc-mode", choices=["open_and_1430", "open_1500"], default="open_and_1430", help="E3 MOC filter")
    nq_bt.add_argument("--data-dir", default=None, help="Processed NQ parquet directory")
    nq_bt.add_argument("--export-csv", default=None, help="Export NQ trades to CSV")
    nq_bt.add_argument("--engine", choices=["fast", "event"], default="fast", help="Execution engine: fast vectorized or event-replay (live runner parity)")

    # nq-audit
    subparsers.add_parser("nq-audit", help="Run 10-invariant NQ Quad-Alpha V1 contract audit")

    # nq-check-live
    nq_chk = subparsers.add_parser("nq-check-live", help="Run NQ live pre-flight readiness checks")
    nq_chk.add_argument("--broker", choices=["mock", "ibkr", "kis"], default=None, help="Target execution broker adapter (default: mock)")
    nq_chk.add_argument("--account", default=None, help="Named account profile ID from accounts.toml")
    nq_chk.add_argument("--accounts-config", default=None, help="Path to accounts.toml")
    nq_chk.add_argument("--host", default=None, help="IBKR TWS host override")
    nq_chk.add_argument("--port", type=int, default=None, help="IBKR TWS port override (e.g. 7497 for Paper)")
    nq_chk.add_argument("--dry-run", action="store_true", help="Force local mock pre-flight (--broker mock alias)")
    nq_chk.add_argument("--skip-tws", action="store_true", help="Skip IBKR TWS socket check")
    nq_chk.add_argument("--skip-kis", action="store_true", help="Skip KIS OTFM1411R check")

    # nq-live
    nq_lv = subparsers.add_parser("nq-live", help="Run NQ Dual-Core / Quad-Alpha V1 live runner (IBKR 1m Feed + Mock/IBKR/KIS Broker)")
    nq_lv.add_argument("--broker", choices=["mock", "ibkr", "kis"], default=None, help="Execution broker adapter (default: mock)")
    nq_lv.add_argument("--account", default=None, help="Named account profile ID from accounts.toml")
    nq_lv.add_argument("--accounts-config", default=None, help="Path to accounts.toml")
    nq_lv.add_argument("--profile", choices=["dual_core", "quad_alpha"], default="dual_core", help="Engine profile (default: dual_core)")
    nq_lv.add_argument("--risk-scale", type=float, default=1.0, help="Risk scaling multiplier e.g. 0.5")
    nq_lv.add_argument("--yes", action="store_true", help="Confirm live real-money execution (required for KIS or IBKR live port)")
    nq_lv.add_argument("--dry-run", action="store_true", help="Force local mock execution broker (--broker mock alias)")
    nq_lv.add_argument("--mnq-only", action="store_true", help="Force MNQ-only orders")
    nq_lv.add_argument("--moc-mode", choices=["open_and_1430", "open_1500"], default="open_and_1430", help="E3 MOC filter")
    nq_lv.add_argument("--capital", type=float, default=50_000.0, help="Initial capital USD")
    nq_lv.add_argument("--host", default=None, help="IBKR TWS host override")
    nq_lv.add_argument("--port", type=int, default=None, help="IBKR TWS port override (7496 live, 7497 paper)")

    args = parser.parse_args()

    if args.command == "backtest":
        cmd_backtest(args)
    elif args.command == "audit":
        cmd_audit(args)
    elif args.command == "review-failures":
        cmd_review_failures()
    elif args.command == "live":
        cmd_live(args)
    elif args.command == "check-live":
        cmd_check_live(args)
    elif args.command == "pack-data":
        from v4.adapters.sim.spot.packer import pack_trading_days
        packed, skipped = pack_trading_days(args.data_dir, args.start, args.end, overwrite=args.overwrite)
        console.print(f"[green]Packed {packed} day(s), skipped {skipped} day(s).[/green]")
    elif args.command == "nq-backtest":
        cmd_nq_backtest(args)
    elif args.command == "nq-audit":
        cmd_nq_audit()
    elif args.command == "nq-check-live":
        cmd_nq_check_live(args)
    elif args.command == "nq-live":
        cmd_nq_live(args)
    else:
        parser.print_help()


if __name__ == "__main__":
    main()
