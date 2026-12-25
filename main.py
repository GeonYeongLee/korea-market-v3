"""
Korea Market v4: Unified Modular Systematic Trading Platform.
CLI Entry point for synthetic tick backtesting, contract verification audit, live trading, and data packing.
"""

from __future__ import annotations

import argparse
import sys
from pathlib import Path

from rich.console import Console
from rich.panel import Panel

from audit.universal_auditor import UniversalStrategyAuditor
from core.logging import setup_logger
from core.utils import configure_utf8_stdio
from v4.strategy.factory import STRATEGY_PROFILES

configure_utf8_stdio()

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
        default=22.0,
        help="Anchor scanner daily change-%% cap (default: 22.0, Champion; legacy F1 28.0)",
    )
    parser.add_argument(
        "--anchor-bo-min-top10",
        type=float,
        default=8.0,
        help="Anchor BREAKOUT min change-%% for turnover rank<=10 (default: 8.0)",
    )
    parser.add_argument(
        "--anchor-bo-min-top20",
        type=float,
        default=10.0,
        help="Anchor BREAKOUT min change-%% for turnover rank 11-20 (default: 10.0)",
    )
    parser.add_argument(
        "--anchor-min-body",
        type=float,
        default=5.5,
        help="Anchor BREAKOUT min body_ret %% (default: 5.5)",
    )
    parser.add_argument(
        "--anchor-slots",
        type=int,
        default=2,
        help="Anchor max daily slots with dynamic full-capital split (default: 2)",
    )
    parser.add_argument(
        "--anchor-regime-caps",
        action=argparse.BooleanOptionalAction,
        default=False,
        help="Anchor RT_A per-regime notional caps (default: off = dynamic split across picks)",
    )
    parser.add_argument(
        "--anchor-bleed-bo",
        action=argparse.BooleanOptionalAction,
        default=False,
        help="Allow BLEED_BO entries when market median < 0 (default: off)",
    )
    parser.add_argument(
        "--anchor-mild-leader",
        action=argparse.BooleanOptionalAction,
        default=False,
        help="Allow MILD_LEADER entries when 0 <= market median < 1 (default: off)",
    )
    parser.add_argument(
        "--anchor-premarket-exit",
        action=argparse.BooleanOptionalAction,
        default=True,
        help="NXT-only 08:30 profit LIMIT exit with 08:55 KRX fallback (default: on)",
    )
    parser.add_argument(
        "--anchor-pm-collar",
        type=float,
        default=0.002,
        help="Protective LIMIT collar pct below 08:30 price for NXT exit (default: 0.002 = 0.2%%)",
    )


def _add_day2_args(parser: argparse.ArgumentParser) -> None:
    """Shared Day-2 gap-down mean-reversion tuning flags for backtest/live subparsers."""
    parser.add_argument(
        "--day2-sl-pct",
        type=float,
        default=0.06,
        help="Day-2 stop-loss fraction (default: 0.06 = -6%%; low-MDD alt: 0.05)",
    )
    parser.add_argument(
        "--day2-tp-pct",
        type=float,
        default=0.10,
        help="Day-2 take-profit LIMIT fraction (default: 0.10 = +10%%)",
    )
    parser.add_argument(
        "--day2-hold-minutes",
        type=int,
        default=120,
        help="Day-2 hard hold timeout in minutes from 09:15 entry (default: 120 = 11:15)",
    )
    parser.add_argument(
        "--day2-slots",
        type=int,
        default=2,
        help="Day-2 max daily slots with STATIC equal capital split (default: 2)",
    )
    parser.add_argument(
        "--day2-min-mkt-med",
        type=float,
        default=0.0,
        help="Day-2 min top-20 turnover median change_pct %% at 09:15 (default: 0.0)",
    )


def _add_open_panic_args(parser: argparse.ArgumentParser) -> None:
    """Shared open_panic_mr tuning flags for backtest/audit/live subparsers."""
    parser.add_argument(
        "--open-p4d-max",
        type=float,
        default=-12.0,
        help="Open-Panic max prior 4-trading-day return %% (default: -12.0)",
    )
    parser.add_argument(
        "--open-gap-max",
        type=float,
        default=-6.0,
        help="Open-Panic max 09:00 opening gap %% (default: -6.0)",
    )
    parser.add_argument(
        "--open-min-adto20",
        type=float,
        default=5_000_000_000.0,
        help="Open-Panic min prior 20-day avg turnover KRW (default: 5,000,000,000)",
    )
    parser.add_argument(
        "--open-hold-minutes",
        type=int,
        default=10,
        help="Open-Panic hold timeout in minutes from 09:00 fill (default: 10 = 09:10)",
    )
    parser.add_argument(
        "--open-slots",
        type=int,
        default=2,
        help="Open-Panic max daily slots with STATIC equal capital split (default: 2)",
    )
    parser.add_argument(
        "--open-sl-pct",
        type=float,
        default=0.0,
        help="Open-Panic optional stop-loss fraction (default: 0.0 = disabled)",
    )
    parser.add_argument(
        "--open-tp-pct",
        type=float,
        default=0.0,
        help="Open-Panic optional take-profit LIMIT fraction (default: 0.0 = disabled)",
    )


def _add_krx_open_panic_args(parser: argparse.ArgumentParser) -> None:
    """Shared krx_open_panic_mr (`PB1_KRX_0902`) tuning flags."""
    parser.add_argument(
        "--krx-open-gap-max",
        type=float,
        default=-4.0,
        help="KRX Open-Panic max 09:00 opening gap %% (default: -4.0)",
    )
    parser.add_argument(
        "--krx-open-r5-max",
        type=float,
        default=-6.0,
        help="KRX Open-Panic max prior 5-trading-day return %% (default: -6.0)",
    )
    parser.add_argument(
        "--krx-open-max-rank",
        type=int,
        default=100,
        help="KRX Open-Panic max 09:00~09:01 turnover rank (default: 100)",
    )
    parser.add_argument(
        "--krx-open-hold-minutes",
        type=int,
        default=8,
        help="KRX Open-Panic hold minutes from 09:02 entry (default: 8 = 09:10)",
    )
    parser.add_argument(
        "--krx-open-slots",
        type=int,
        default=2,
        help="KRX Open-Panic max daily slots (default: 2)",
    )
    parser.add_argument(
        "--krx-open-bull-only",
        action=argparse.BooleanOptionalAction,
        default=True,
        help="KRX Open-Panic bull regime gate prev_ks_trend >= 0 (default: on)",
    )


def _add_nxt_pm_panic_args(parser: argparse.ArgumentParser) -> None:
    """Shared nxt_pm_panic_mr (`FAM_A` 08:02->08:30) tuning flags."""
    parser.add_argument(
        "--nxt-pm-gap-max",
        type=float,
        default=-6.0,
        help="NXT Premarket Panic max 08:00 gap %% (default: -6.0)",
    )
    parser.add_argument(
        "--nxt-pm-min-turnover",
        type=float,
        default=200_000_000.0,
        help="NXT Premarket Panic min 08:00~08:01 cumulative turnover KRW (default: 200,000,000)",
    )
    parser.add_argument(
        "--nxt-pm-hold-minutes",
        type=int,
        default=28,
        help="NXT Premarket Panic hold minutes from 08:02 entry (default: 28 = 08:30)",
    )
    parser.add_argument(
        "--nxt-pm-slots",
        type=int,
        default=2,
        help="NXT Premarket Panic max daily slots (default: 2)",
    )
    parser.add_argument(
        "--nxt-pm-buy-collar",
        type=float,
        default=0.002,
        help="NXT Premarket Panic BUY LIMIT collar fraction (default: 0.002 = 0.2%%)",
    )
    parser.add_argument(
        "--nxt-pm-sell-collar",
        type=float,
        default=0.002,
        help="NXT Premarket Panic SELL LIMIT collar fraction (default: 0.002 = 0.2%%)",
    )


def _add_strategy_arg(parser: argparse.ArgumentParser) -> None:
    parser.add_argument(
        "--strategy",
        choices=STRATEGY_PROFILES,
        default="anchor_overnight",
        help="Strategy profile (default: anchor_overnight)",
    )


def _add_backtest_args(bt_parser: argparse.ArgumentParser) -> None:
    _add_strategy_arg(bt_parser)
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
        choices=["tick"],
        default="tick",
        help="Synthetic ticks reconstructed from minute data (only supported feed)",
    )
    bt_parser.add_argument(
        "--data-dir", default=None, help="Custom path to daily 1-min parquet data directory"
    )
    bt_parser.add_argument(
        "--export-csv", default=None, help="Custom output path for trade details CSV"
    )
    bt_parser.add_argument("--no-export", action="store_true", help="Disable automatic CSV export")
    bt_parser.add_argument(
        "--audit-log",
        action="store_true",
        default=False,
        help="Emit structured JSONL audit log for reconciliation",
    )
    _add_anchor_args(bt_parser)
    _add_day2_args(bt_parser)
    _add_open_panic_args(bt_parser)
    _add_krx_open_panic_args(bt_parser)
    _add_nxt_pm_panic_args(bt_parser)
    bt_parser.add_argument(
        "--anchor-skip-bull-leader", action="store_true", help="Skip BULL_LEADER entries in replay"
    )


def main() -> None:
    parser = argparse.ArgumentParser(description="Korea Market v4 Systematic Trading CLI")
    subparsers = parser.add_subparsers(dest="command", help="Command to execute")

    # backtest
    bt_parser = subparsers.add_parser(
        "backtest", help="Run unified v4 deterministic synthetic tick backtest"
    )
    _add_backtest_args(bt_parser)

    # audit
    audit_parser = subparsers.add_parser(
        "audit", help="Run Universal Strategy Contract Suite audit (v4)"
    )
    _add_strategy_arg(audit_parser)
    audit_parser.add_argument(
        "--ambiguity-mode",
        choices=["pessimistic", "optimistic"],
        default="pessimistic",
        help="Ambiguity mode to test",
    )
    _add_open_panic_args(audit_parser)
    _add_krx_open_panic_args(audit_parser)
    _add_nxt_pm_panic_args(audit_parser)

    # review-failures
    subparsers.add_parser("review-failures", help="Show past issues and failure checklist")

    # live
    live_parser = subparsers.add_parser(
        "live", help="Run unified v4 live cash trading on KIS REAL (requires --yes)"
    )
    live_parser.add_argument(
        "--yes", action="store_true", help="Confirm real cash execution safety gate"
    )
    _add_strategy_arg(live_parser)
    live_parser.add_argument(
        "--capital", type=float, default=10_000_000.0, help="Initial capital in KRW"
    )
    live_parser.add_argument(
        "--nowait", action="store_true", help="Skip waiting for 09:00 market open"
    )
    live_parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Run pre-market sync only without starting event loop",
    )
    _add_anchor_args(live_parser)
    _add_day2_args(live_parser)
    _add_open_panic_args(live_parser)
    _add_krx_open_panic_args(live_parser)
    _add_nxt_pm_panic_args(live_parser)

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
