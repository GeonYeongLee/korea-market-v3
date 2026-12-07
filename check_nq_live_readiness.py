"""
Pre-Flight Live Readiness Verification for NQ Quad-Alpha V1 (IBKR TWS 1m Feed + Mock/IBKR/KIS Broker).
"""
from __future__ import annotations

import os
import socket
import sys
from typing import Optional

from rich.console import Console
from rich.table import Table

from audit.nq_verifier import NqContractAuditor
from config.settings import settings
from v4.adapters.ibkr import IbkrFuturesBrokerAdapter, resolve_cme_front_month, resolve_kis_cme_symbol
from v4.adapters.kis_futures import KisFuturesLiveBrokerAdapter
from v4.adapters.mock_futures import MockFuturesBrokerAdapter


def run_nq_preflight_checks(
    broker_type: str = "mock",
    skip_tws: bool = False,
    skip_kis: bool = False,
    host: Optional[str] = None,
    port: Optional[int] = None,
) -> bool:
    eff_broker = str(broker_type or "mock").strip().lower()
    eff_host = host or os.getenv("IBKR_TWS_HOST", "127.0.0.1")
    eff_port = int(port if port is not None else os.getenv("IBKR_TWS_PORT", "7496"))

    console = Console()
    tbl = Table(title=f"🛫 NQ Quad-Alpha V1 Live Readiness Check (Broker={eff_broker.upper()})", header_style="bold cyan")
    tbl.add_column("Check", style="bold")
    tbl.add_column("Status", justify="center")
    tbl.add_column("Details", style="dim")
    all_ok = True

    # 1. 10-Invariant Audit
    rep = NqContractAuditor().audit()
    all_ok &= rep.passed
    tbl.add_row(
        "10-Invariant Strategy Audit",
        "[green]PASS[/green]" if rep.passed else "[red]FAIL[/red]",
        f"{rep.passed_count}/{rep.total_count} invariants passed",
    )

    # 2. Front-Month CME Resolution
    nq_sym, yyyymm = resolve_cme_front_month("NQ")
    mnq_sym, _ = resolve_cme_front_month("MNQ")
    kis_nq, _ = resolve_kis_cme_symbol("NQ")
    kis_mnq, _ = resolve_kis_cme_symbol("MNQ")
    tbl.add_row("CME Front-Month Resolver", "[green]PASS[/green]", f"IBKR={nq_sym}/{mnq_sym} | KIS={kis_nq}/{kis_mnq} ({yyyymm})")

    # 3. Target Execution Broker Check
    if eff_broker == "mock":
        mock_ok, mock_msg = MockFuturesBrokerAdapter().check_connectivity()
        all_ok &= mock_ok
        tbl.add_row("Broker Adapter (MOCK)", "[green]PASS[/green]" if mock_ok else "[red]FAIL[/red]", mock_msg)
        tbl.add_row("KIS Overseas Futures Check", "[yellow]SKIP[/yellow]", "Not required in default --broker mock mode")
    elif eff_broker == "ibkr":
        ibkr_brk = IbkrFuturesBrokerAdapter(host=eff_host, port=eff_port)
        if not skip_tws:
            ib_ok, ib_msg = ibkr_brk.check_connectivity()
            all_ok &= ib_ok
            tbl.add_row(f"Broker Adapter ({ibkr_brk.broker_name})", "[green]PASS[/green]" if ib_ok else "[red]FAIL[/red]", ib_msg)
        else:
            tbl.add_row(f"Broker Adapter ({ibkr_brk.broker_name})", "[yellow]SKIP[/yellow]", "Skipped (--skip-tws)")
    elif eff_broker == "kis":
        cfg = settings.switch_env("real")
        cano = os.getenv("KIS_FUTURES_CANO", "").strip() or cfg.cano
        acnt = os.getenv("KIS_FUTURES_ACNT_PRDT_CD", "08").strip() or "08"
        creds_ok = bool(cfg.app_key and cfg.app_secret and cano)
        all_ok &= creds_ok
        tbl.add_row(
            "KIS Overseas Futures Creds",
            "[green]PASS[/green]" if creds_ok else "[red]FAIL[/red]",
            f"CANO={cano or 'MISSING'}-{acnt} | Key={'SET' if cfg.app_key else 'MISSING'}",
        )
        if not skip_kis and creds_ok:
            try:
                broker = KisFuturesLiveBrokerAdapter(cfg=cfg, dry_run=False)
                ok, msg = broker.check_connectivity()
                all_ok &= ok
                tbl.add_row("KIS OTFM1411R Deposit Check", "[green]PASS[/green]" if ok else "[red]FAIL[/red]", msg)
            except Exception as exc:
                all_ok = False
                tbl.add_row("KIS OTFM1411R Deposit Check", "[red]FAIL[/red]", str(exc))
        else:
            tbl.add_row("KIS OTFM1411R Deposit Check", "[yellow]SKIP[/yellow]", "Skipped (--skip-kis or missing creds)")
    else:
        all_ok = False
        tbl.add_row("Broker Adapter", "[red]FAIL[/red]", f"Unknown broker_type={broker_type!r}")

    # 4. IBKR TWS Feed Socket Reachability (used for 1m CME market data in ALL modes)
    if not skip_tws:
        try:
            with socket.create_connection((eff_host, eff_port), timeout=2.0):
                pass
            tbl.add_row("IBKR TWS 1m Feed Socket", "[green]PASS[/green]", f"{eff_host}:{eff_port} reachable")
        except Exception as exc:
            all_ok = False
            tbl.add_row("IBKR TWS 1m Feed Socket", "[red]FAIL[/red]", f"{eff_host}:{eff_port} unreachable ({exc})")
    else:
        tbl.add_row("IBKR TWS 1m Feed Socket", "[yellow]SKIP[/yellow]", f"{eff_host}:{eff_port} skipped (--skip-tws)")

    console.print(tbl)
    return all_ok


if __name__ == "__main__":
    import argparse

    parser = argparse.ArgumentParser(description="NQ Live Pre-Flight Readiness Check")
    parser.add_argument("--broker", choices=["mock", "ibkr", "kis"], default="mock")
    parser.add_argument("--host", default=None)
    parser.add_argument("--port", type=int, default=None)
    parser.add_argument("--dry-run", action="store_true")
    parser.add_argument("--skip-tws", action="store_true")
    parser.add_argument("--skip-kis", action="store_true")
    cli_args = parser.parse_args()
    eff_brk = "mock" if cli_args.dry_run else cli_args.broker
    ok = run_nq_preflight_checks(
        broker_type=eff_brk,
        skip_tws=bool(cli_args.skip_tws),
        skip_kis=bool(cli_args.skip_kis),
        host=cli_args.host,
        port=cli_args.port,
    )
    sys.exit(0 if ok else 1)
