"""
Korea Market v4: Unified Modular Systematic Trading Platform.
CLI Entry point for pure 1-minute bar backtesting, contract verification audit, live trading, and data packing.
"""

from __future__ import annotations

import sys
from pathlib import Path

# Ensure UTF-8 output on Windows console
if sys.platform == "win32":
    try:
        sys.stdout.reconfigure(encoding="utf-8")
        sys.stderr.reconfigure(encoding="utf-8")
    except (OSError, ValueError, AttributeError):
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
    from v4.cli import cmd_v4_backtest

    cmd_v4_backtest(args, console=console)


def cmd_audit(args: argparse.Namespace) -> None:
    """Runs Universal Strategy Contract Verification Suite on assembled v4 strategy."""
    from v4.strategy.factory import build_v4_strategies, resolve_strategy_name

    profile_name = resolve_strategy_name(args)
    strategies = build_v4_strategies(args, execution_mode=args.ambiguity_mode)
    auditor = UniversalStrategyAuditor()

    all_passed = True
    for strategy in strategies:
        console.print(
            Panel(
                f"[bold cyan]Universal Strategy Contract Suite (v4)[/bold cyan]\n"
                f"• Profile         : [bold white]{profile_name}[/bold white] -> [yellow]{strategy.name}[/yellow]\n"
                f"• Ambiguity Mode  : [yellow]{args.ambiguity_mode}[/yellow]\n"
                f"• North Star Goal : [bold green]0% Simulation-to-Live Discrepancy[/bold green]",
                title="[bold magenta]🛡️ Initializing Strategy Contract Audit[/bold magenta]",
                expand=False,
            )
        )
        report = auditor.audit(strategy)
        console.print("")
        console.print(report.render_table())
        console.print("")
        if not report.passed:
            all_passed = False
            failed_count = report.total_checks - report.passed_checks
            console.print(
                Panel(
                    f"[bold red]❌ AUDIT FAILED ({failed_count} Violations)[/bold red]\n치명적 불변 계약 위반 발견.",
                    title="[bold red]🚨 Audit Rejected[/bold red]",
                    expand=False,
                )
            )
        else:
            console.print(
                Panel(
                    f"[bold green]✅ ALL CONTRACTS PASSED ({report.passed_checks}/{report.total_checks})[/bold green]\n"
                    f"Lookahead 0%, KRX 호가 규격 등 실전 배포 계약을 100% 충족하였습니다.",
                    title="[bold green]🏆 Audit Approved[/bold green]",
                    expand=False,
                )
            )

    sys.exit(0 if all_passed else 1)


def cmd_review_failures() -> None:
    """Prints the Failure & Lessons checklist for quick review."""
    path = Path(__file__).parent / "docs" / "00_FAILURES_AND_LESSONS.md"
    if path.exists():
        with path.open(encoding="utf-8") as f:
            console.print(f.read())
    else:
        console.print("[red]docs/00_FAILURES_AND_LESSONS.md not found![/red]")


def cmd_live(args: argparse.Namespace) -> None:
    """Runs unified v4 live real cash trading on KIS REAL (requires --yes)."""
    if not args.yes:
        console.print(
            Panel(
                "[bold red]🚨 Safety Guard: Live real cash trading requires the '--yes' confirmation flag.[/bold red]\n"
                "Execution aborted to prevent accidental real-money orders.\n\n"
                "To confirm live real trading, run:\n"
                "  [bold yellow]python main.py live --yes[/bold yellow]",
                title="[bold red]Live Trading Refused[/bold red]",
                border_style="red",
            )
        )
        sys.exit(1)

    from v4.live_cli import cmd_v4_live

    cmd_v4_live(args, console=console)


def cmd_check_live(args: argparse.Namespace) -> None:
    """Runs pre-flight readiness checks."""
    from check_live_readiness import run_preflight_checks

    all_passed = run_preflight_checks(env_override=args.env, skip_ws=args.skip_ws)
    sys.exit(0 if all_passed else 1)


def _add_anchor_args(parser: argparse.ArgumentParser) -> None:
    """Shared anchor tuning flags for backtest/live subparsers."""
    parser.add_argument(
        "--anchor-hold-minutes",
        type=int,
        default=None,
        help=(
            "Anchor overnight gap<0 hold minutes from KRX open before market exit "
            "(default: 0 = KRX 08:55 opening-call auction exit regardless of gap sign)"
        ),
    )
    parser.add_argument(
        "--anchor-deep-gap-pct",
        type=float,
        default=None,
        help=(
            "Anchor deep-gap immediate-exit threshold %% vs entry avg price "
            "(default: None, unified with hold=0 auction exit)"
        ),
    )
    parser.add_argument(
        "--anchor-leader-only",
        action="store_true",
        default=False,
        help=(
            "Anchor H3 selection: skip the BREAKOUT bucket and route BULL/MILD "
            "days to LEADER only (panel-best per reports/signal_mining/)"
        ),
    )
    parser.add_argument(
        "--anchor-max-change",
        type=float,
        default=28.0,
        help="Anchor scanner daily change-% cap (default: 28.0, F1; legacy 22.0)",
    )
    parser.add_argument(
        "--anchor-bo-min-top10",
        type=float,
        default=5.0,
        help="Anchor BREAKOUT min change-%% for turnover rank<=10 (default: 5.0, F1; legacy 8.0)",
    )
    parser.add_argument(
        "--anchor-bo-min-top20",
        type=float,
        default=8.0,
        help="Anchor BREAKOUT min change-%% for turnover rank 11-20 (default: 8.0, F1; legacy 10.0)",
    )
    parser.add_argument(
        "--anchor-min-body",
        type=float,
        default=5.5,
        help="Anchor BREAKOUT min body_ret %% (default: 5.5)",
    )
    parser.add_argument(
        "--anchor-regime-caps",
        action=argparse.BooleanOptionalAction,
        default=True,
        help="Anchor RT_A per-regime notional caps (default: on; --no-anchor-regime-caps = flat 5M)",
    )


def main() -> None:
    parser = argparse.ArgumentParser(description="Korea Market v4 Systematic Trading CLI")
    subparsers = parser.add_subparsers(dest="command", help="Command to execute")

    # backtest
    bt_parser = subparsers.add_parser(
        "backtest", help="Run unified v4 deterministic pure 1-minute bar backtest"
    )
    bt_parser.add_argument(
        "--strategy",
        choices=["all_weather", "anchor_overnight", "vcp_intraday", "combined", "combined_vcp"],
        default=None,
        help="Strategy profile",
    )
    bt_parser.add_argument("--scanner", default="all_weather", help="Scanner module name")
    bt_parser.add_argument("--entry", default="all_weather", help="Entry module name")
    bt_parser.add_argument("--exit", default="all_weather", help="Exit module name")
    bt_parser.add_argument(
        "--start",
        default="2026-01-02",
        help="Start date (YYYY-MM-DD or YYYYMMDD, default: 2026-01-02)",
    )
    bt_parser.add_argument(
        "--end", default="2026-11-02", help="End date (YYYY-MM-DD or YYYYMMDD, default: 2026-11-02)"
    )
    bt_parser.add_argument(
        "--capital",
        type=float,
        default=10_000_000.0,
        help="Initial capital in KRW (default: 10,000,000)",
    )
    bt_parser.add_argument(
        "--mode",
        choices=["pessimistic", "optimistic", "dual"],
        default="pessimistic",
        help="Ambiguity mode (default: pessimistic)",
    )
    bt_parser.add_argument(
        "--feed",
        choices=["bar", "tick"],
        default="bar",
        help="Feed model: 'bar' (default, 1m bars) or 'tick' (synthetic ticks; all_weather only)",
    )
    bt_parser.add_argument(
        "--slots", type=int, default=None, help="Fixed daily slots (overrides dynamic slots)"
    )
    bt_parser.add_argument(
        "--data-dir", default=None, help="Custom path to daily 1-min parquet data directory"
    )
    bt_parser.add_argument(
        "--min-gap", type=float, default=0.00, help="Min morning gap (default: 0.00 = 0.0%%)"
    )
    bt_parser.add_argument(
        "--max-gap",
        type=float,
        default=None,
        help="Max morning gap override (default: strategy default)",
    )
    bt_parser.add_argument(
        "--max-mae",
        type=float,
        default=None,
        help="Max pre-breakout drop override (default: strategy default)",
    )
    bt_parser.add_argument(
        "--export-csv", default=None, help="Custom output path for trade details CSV"
    )
    bt_parser.add_argument(
        "--dynamic",
        dest="dynamic",
        action="store_true",
        default=True,
        help="Adaptive variables (default: True)",
    )
    bt_parser.add_argument(
        "--fixed", dest="dynamic", action="store_false", help="Fixed fallback constants"
    )
    bt_parser.add_argument("--no-export", action="store_true", help="Disable automatic CSV export")
    bt_parser.add_argument(
        "--audit-log",
        action="store_true",
        default=False,
        help="Emit structured JSONL audit log for reconciliation",
    )
    bt_parser.add_argument(
        "--strict-v3-parity",
        action="store_true",
        default=False,
        help="Pin 09:01~09:15 schedule & re-enable Bar0 bar SL (v3 parity)",
    )
    _add_anchor_args(bt_parser)
    # audit
    audit_parser = subparsers.add_parser(
        "audit", help="Run Universal Strategy Contract Suite audit (v4)"
    )
    audit_parser.add_argument(
        "--strategy",
        choices=["all_weather", "anchor_overnight", "vcp_intraday", "combined", "combined_vcp"],
        default=None,
        help="Strategy profile",
    )
    audit_parser.add_argument(
        "--scanner", default="all_weather", help="Scanner module name (default: all_weather)"
    )
    audit_parser.add_argument(
        "--entry", default="all_weather", help="Entry module name (default: all_weather)"
    )
    audit_parser.add_argument(
        "--exit", default="all_weather", help="Exit module name (default: all_weather)"
    )
    audit_parser.add_argument(
        "--ambiguity-mode",
        choices=["pessimistic", "optimistic"],
        default="pessimistic",
        help="Ambiguity mode to test",
    )

    # review-failures
    subparsers.add_parser("review-failures", help="Show past issues and failure checklist")

    # live
    live_parser = subparsers.add_parser(
        "live", help="Run unified v4 live cash trading on KIS REAL (requires --yes)"
    )
    live_parser.add_argument(
        "--yes", action="store_true", help="Confirm real cash execution safety gate"
    )
    live_parser.add_argument(
        "--strategy",
        choices=["all_weather", "anchor_overnight", "vcp_intraday", "combined", "combined_vcp"],
        default=None,
        help="Strategy profile",
    )
    live_parser.add_argument("--scanner", default="all_weather", help="Scanner module name")
    live_parser.add_argument("--entry", default="all_weather", help="Entry module name")
    live_parser.add_argument("--exit", default="all_weather", help="Exit module name")
    live_parser.add_argument(
        "--capital", type=float, default=10_000_000.0, help="Initial capital in KRW"
    )
    live_parser.add_argument(
        "--nowait", action="store_true", help="Skip waiting for 09:00 market open"
    )
    live_parser.add_argument(
        "--v4",
        action="store_true",
        help="(Deprecated no-op) Unified v4 engine is now always default",
    )
    live_parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Run pre-market sync only without starting event loop",
    )
    live_parser.add_argument(
        "--poll-interval",
        type=float,
        default=0.0,
        help="Minimum condition poll cycle seconds (0 = auto from KIS API TPS)",
    )
    _add_anchor_args(live_parser)

    # check-live
    check_parser = subparsers.add_parser("check-live", help="Run pre-flight live readiness checks")
    check_parser.add_argument(
        "--env", choices=["vts", "real"], default="real", help="Environment to check (vts/real)"
    )
    check_parser.add_argument(
        "--skip-ws", action="store_true", help="Skip WebSocket connectivity handshake"
    )

    # pack-data
    pack_parser = subparsers.add_parser(
        "pack-data", help="Pack daily per-symbol parquets into single-file presorted caches"
    )
    pack_parser.add_argument("--start", default=None, help="Start date (YYYY-MM-DD or YYYYMMDD)")
    pack_parser.add_argument("--end", default=None, help="End date (YYYY-MM-DD or YYYYMMDD)")
    pack_parser.add_argument("--data-dir", default=None, help="Dataset directory path")
    pack_parser.add_argument(
        "--overwrite", action="store_true", help="Overwrite existing packed files"
    )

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
        from v4.adapters.backtest.packer import pack_trading_days

        packed, skipped = pack_trading_days(
            args.data_dir, args.start, args.end, overwrite=args.overwrite
        )
        console.print(f"[green]Packed {packed} day(s), skipped {skipped} day(s).[/green]")
    else:
        parser.print_help()


if __name__ == "__main__":
    main()
