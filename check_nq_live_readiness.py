"""Backward-compatible shim: delegate to v4.app.preflight futures check."""
from __future__ import annotations

import argparse
import sys
from types import SimpleNamespace

from v4.app.preflight import run_futures_preflight


def run_nq_preflight_checks(broker_type: str = "mock", skip_tws: bool = False, skip_kis: bool = False, host=None, port=None) -> bool:
    args = SimpleNamespace(broker=broker_type, dry_run=(broker_type == "mock"), skip_tws=skip_tws, skip_kis=skip_kis, host=host, port=port, account=None, accounts_config=None, env=None)
    return run_futures_preflight(args)


if __name__ == "__main__":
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
