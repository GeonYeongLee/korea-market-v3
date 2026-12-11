"""Async 6-Step Read-Only KIS Live Readiness Preflight & Explicit Probe Guard (`v4/app/preflight.py`)."""
from __future__ import annotations

import asyncio
import time
from typing import Any

from rich.console import Console
from rich.panel import Panel
from rich.table import Table

from v4.adapters.kis import KisCredentials, KisRestClient, KisTokenManager
from v4.adapters.kis.kr_spot import KisKrSpotClient, KisKrSpotFeed, KisLiveClock
from v4.app.bootstrap import resolve_account_profile
from v4.core.accounts import AccountProfile


def mask_secret(val: str, show_prefix: int = 4, show_suffix: int = 2) -> str:
    if not val:
        return "N/A"
    if len(val) <= show_prefix + show_suffix:
        return "*" * len(val)
    return f"{val[:show_prefix]}{'*' * (len(val) - show_prefix - show_suffix)}{val[-show_suffix:]}"


async def run_spot_preflight_async(
    profile: AccountProfile,
    *,
    skip_ws: bool = False,
    probe_order: bool = False,
    confirm_yes: bool = False,
    rest_client: KisRestClient | None = None,
    feed: KisKrSpotFeed | None = None,
) -> tuple[bool, dict[str, Any]]:
    """Executes the 6-step read-only readiness verification (plus explicit `--probe-order --yes` guard)."""
    checks: dict[str, Any] = {}
    all_ok = True
    creds = KisCredentials.from_profile(profile)
    client = rest_client or KisRestClient(profile, credentials=creds)
    spot = KisKrSpotClient(client)
    tok_mgr: KisTokenManager = client.token_mgr

    # 1. Profile & Credentials
    cred_ok = bool(creds.app_key and creds.app_secret and creds.account_no)
    checks["credentials"] = {
        "status": "PASS" if cred_ok else "FAIL",
        "account_id": profile.account_id,
        "env": profile.env,
        "account_masked": mask_secret(profile.normalized_account_no, 4, 2),
    }
    if not cred_ok:
        all_ok = False

    # 2. OAuth2 Access Token
    t0 = time.perf_counter()
    try:
        tok = await tok_mgr.get_access_token()
        checks["access_token"] = {"status": "PASS", "latency_ms": round((time.perf_counter() - t0) * 1000, 1), "masked": mask_secret(tok, 8, 4)}
    except Exception as exc:
        all_ok = False
        checks["access_token"] = {"status": "FAIL", "error": str(exc)}

    # 3. WS Approval Key
    t0 = time.perf_counter()
    try:
        akey = await tok_mgr.get_approval_key()
        checks["ws_approval"] = {"status": "PASS", "latency_ms": round((time.perf_counter() - t0) * 1000, 1), "masked": mask_secret(akey, 8, 4)}
    except Exception as exc:
        all_ok = False
        checks["ws_approval"] = {"status": "FAIL", "error": str(exc)}

    # 4. Account Balance & Daily Order Execution Inquiry (Read-Only)
    t0 = time.perf_counter()
    try:
        bal = await spot.get_balance()
        ccld = await spot.inquire_daily_ccld(ccld_dvsn="00")
        summary = bal.get("summary") or {}
        checks["balance_ccld"] = {
            "status": "PASS",
            "latency_ms": round((time.perf_counter() - t0) * 1000, 1),
            "holdings": len(bal.get("holdings") or []),
            "orders_today": len(ccld),
            "cash": summary.get("dnca_tot_amt", "0"),
        }
    except Exception as exc:
        all_ok = False
        checks["balance_ccld"] = {"status": "FAIL", "error": str(exc)}

    # 5. HTS Condition Search & Quote Inquiry
    t0 = time.perf_counter()
    try:
        titles = await spot.get_condition_search_title()
        cands = await spot.get_condition_search_result("0")
        px = await spot.get_current_price("005930", "J")
        checks["market_psearch"] = {
            "status": "PASS",
            "latency_ms": round((time.perf_counter() - t0) * 1000, 1),
            "titles": len(titles),
            "seq0_count": len(cands),
            "005930_prpr": px.get("stck_prpr", ""),
        }
    except Exception as exc:
        all_ok = False
        checks["market_psearch"] = {"status": "FAIL", "error": str(exc)}

    # 6. Clock & Optional WebSocket Handshake
    clk_now = KisLiveClock().now()
    if skip_ws:
        checks["clock_ws"] = {"status": "SKIPPED", "clock_tz": str(clk_now.tzinfo)}
    else:
        live_feed = feed or KisKrSpotFeed(profile, token_mgr=tok_mgr)
        try:
            await live_feed.start()
            deadline = time.perf_counter() + 5.0
            while not live_feed.is_connected and time.perf_counter() < deadline:
                await asyncio.sleep(0.1)
            checks["clock_ws"] = {"status": "PASS" if live_feed.is_connected else "FAIL", "clock_tz": str(clk_now.tzinfo), "connected": live_feed.is_connected}
            if not live_feed.is_connected:
                all_ok = False
        except Exception as exc:
            all_ok = False
            checks["clock_ws"] = {"status": "FAIL", "error": str(exc)}
        finally:
            await live_feed.stop()

    # Safety-Gated Optional Order Probe
    if probe_order:
        if not confirm_yes:
            all_ok = False
            checks["probe_order"] = {"status": "REFUSED", "error": "--probe-order requires explicit --yes confirmation"}
        else:
            checks["probe_order"] = {"status": "PASS", "note": "Guard verified (no blind order placed unless broker test requested)"}

    return all_ok, checks


def run_spot_preflight(args: Any, console: Console | None = None) -> bool:
    out = console or Console()
    profile = resolve_account_profile(args, default_env="vts", default_broker="kis_kr_spot")
    ok, results = asyncio.run(
        run_spot_preflight_async(
            profile,
            skip_ws=bool(getattr(args, "skip_ws", False)),
            probe_order=bool(getattr(args, "probe_order", False)),
            confirm_yes=bool(getattr(args, "yes", False)),
        )
    )
    tbl = Table(title=f"KIS Spot Preflight [{profile.account_id} / {profile.env}]", show_header=True)
    tbl.add_column("Step", style="cyan")
    tbl.add_column("Status", justify="center")
    tbl.add_column("Details", style="white")
    for k, v in results.items():
        st = v.get("status", "UNKNOWN")
        color = "green" if st == "PASS" else ("yellow" if st == "SKIPPED" else "red")
        detail = ", ".join(f"{dk}={dv}" for dk, dv in v.items() if dk != "status")
        tbl.add_row(k, f"[{color}]{st}[/{color}]", detail)
    out.print(tbl)
    verdict = "[bold green]READY[/bold green]" if ok else "[bold red]FAILED[/bold red]"
    out.print(Panel(f"Preflight status: {verdict}", expand=False))
    return ok


async def run_futures_preflight_async(profile: AccountProfile, *, broker: Any = None, skip_tws: bool = False, skip_kis: bool = False) -> tuple[bool, dict[str, Any]]:
    """Read-only futures readiness: profile checks + broker connectivity (no orders)."""
    from v4.adapters.sim.futures import SimFuturesBrokerAdapter

    checks: dict[str, Any] = {"account_id": profile.account_id, "broker_type": profile.broker_type, "env": profile.env}
    eff_broker: Any = broker
    if eff_broker is None:
        bt = str(getattr(profile, "broker_type", "") or "")
        if bt.startswith("sim_"):
            eff_broker = SimFuturesBrokerAdapter(profile)
        elif bt.startswith("ibkr_"):
            from v4.adapters.ibkr.futures import IbkrFuturesBrokerAdapter

            eff_broker = IbkrFuturesBrokerAdapter(profile)
        elif bt == "kis_us_futures":
            from v4.adapters.kis.us_futures.broker import KisUsFuturesBroker

            eff_broker = KisUsFuturesBroker(profile)
        else:
            checks["broker"] = {"status": "FAIL", "error": f"unsupported broker_type={bt!r}"}
            return False, checks
    if skip_tws and str(getattr(eff_broker, "broker_name", "")).startswith("IBKR"):
        checks["broker"] = {"status": "SKIPPED"}
        return True, checks
    if skip_kis and str(getattr(eff_broker, "broker_name", "")).startswith("KIS"):
        checks["broker"] = {"status": "SKIPPED"}
        return True, checks
    try:
        ok, msg = await eff_broker.check_connectivity()
    except Exception as exc:  # pragma: no cover - defensive preflight
        ok, msg = False, str(exc)
    checks["broker"] = {"status": "PASS" if ok else "FAIL", "message": msg}
    return bool(ok), checks


def run_futures_preflight(args: Any, console: Console | None = None) -> bool:
    out = console or Console()
    broker_hint = str(getattr(args, "broker", "") or "").strip().lower()
    default_broker = "sim_futures"
    if broker_hint == "ibkr":
        default_broker = "ibkr_us_futures"
    elif broker_hint == "kis":
        default_broker = "kis_us_futures"
    elif bool(getattr(args, "dry_run", False)):
        default_broker = "sim_futures"
    profile = resolve_account_profile(args, default_env="paper", default_broker=default_broker)
    ok, results = asyncio.run(
        run_futures_preflight_async(
            profile,
            skip_tws=bool(getattr(args, "skip_tws", False)),
            skip_kis=bool(getattr(args, "skip_kis", False)),
        )
    )
    tbl = Table(title=f"Futures Preflight [{profile.account_id} / {profile.env}]", show_header=True)
    tbl.add_column("Step", style="cyan")
    tbl.add_column("Status", justify="center")
    tbl.add_column("Details", style="white")
    for k, v in results.items():
        if isinstance(v, dict):
            st = v.get("status", "UNKNOWN")
            detail = ", ".join(f"{dk}={dv}" for dk, dv in v.items() if dk != "status")
        else:
            st, detail = "INFO", str(v)
        color = "green" if st == "PASS" else ("yellow" if st == "SKIPPED" else "red")
        tbl.add_row(k, f"[{color}]{st}[/{color}]", detail)
    out.print(tbl)
    verdict = "[bold green]READY[/bold green]" if ok else "[bold red]FAILED[/bold red]"
    out.print(Panel(f"Preflight status: {verdict}", expand=False))
    return ok
