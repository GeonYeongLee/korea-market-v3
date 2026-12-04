"""
Pre-Flight Live Readiness Verification for NQ Quad-Alpha V1 (KIS Overseas Futures + IBKR TWS).
"""
from __future__ import annotations

import os
import socket
import sys
from pathlib import Path

from rich.console import Console
from rich.table import Table

from audit.nq_verifier import NqContractAuditor
from config.settings import settings
from v4.adapters.ibkr import resolve_cme_front_month, resolve_kis_cme_symbol
from v4.adapters.kis_futures import KisFuturesLiveBrokerAdapter


def run_nq_preflight_checks(skip_tws: bool = False, skip_kis: bool = False) -> bool:
    console = Console()
    tbl = Table(title="🛫 NQ Quad-Alpha V1 Live Readiness Check", header_style="bold cyan")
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

    # 3. KIS Overseas Futures Credentials & Margin Inquiry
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
            broker = KisFuturesLiveBrokerAdapter(cfg=cfg, dry_run=True)
            res = broker.inquire_margin_detail()
            ok = str(res.get("rt_cd", "")) == "0"
            all_ok &= ok
            tbl.add_row(
                "KIS OTFM1412R Margin Check",
                "[green]PASS[/green]" if ok else "[red]FAIL[/red]",
                f"rt_cd={res.get('rt_cd')} msg={res.get('msg1', '')}",
            )
        except Exception as exc:
            all_ok = False
            tbl.add_row("KIS OTFM1412R Margin Check", "[red]FAIL[/red]", str(exc))
    else:
        tbl.add_row("KIS OTFM1412R Margin Check", "[yellow]SKIP[/yellow]", "Skipped (--skip-kis or missing creds)")

    # 4. IBKR TWS Socket Reachability
    host = os.getenv("IBKR_TWS_HOST", "127.0.0.1")
    port = int(os.getenv("IBKR_TWS_PORT", "7496"))
    if not skip_tws:
        try:
            with socket.create_connection((host, port), timeout=2.0):
                pass
            tbl.add_row("IBKR TWS Socket", "[green]PASS[/green]", f"{host}:{port} reachable")
        except Exception as exc:
            all_ok = False
            tbl.add_row("IBKR TWS Socket", "[red]FAIL[/red]", f"{host}:{port} unreachable ({exc})")
    else:
        tbl.add_row("IBKR TWS Socket", "[yellow]SKIP[/yellow]", f"{host}:{port} skipped (--skip-tws)")

    console.print(tbl)
    return all_ok


if __name__ == "__main__":
    ok = run_nq_preflight_checks(skip_tws="--skip-tws" in sys.argv, skip_kis="--skip-kis" in sys.argv)
    sys.exit(0 if ok else 1)
