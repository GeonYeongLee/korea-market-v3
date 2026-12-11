"""IBKR contract qualification and account filtering helpers."""
from __future__ import annotations

import logging
from typing import Any

logger = logging.getLogger("korea_market.v4.adapters.ibkr.qualify")


async def qualify_contract(broker: Any, symbol: str) -> Any:
    contract = broker._build_contract(symbol)
    ib = broker._ib
    if symbol not in broker._qualified_contracts and ib is not None and hasattr(ib, "qualifyContractsAsync"):
        try:
            res = await ib.qualifyContractsAsync(contract)
            if res:
                contract = res[0]
        except Exception as exc:
            logger.warning("IBKR qualifyContractsAsync failed for %s: %s", symbol, exc)
    broker._qualified_contracts[symbol] = contract
    return contract


def is_futures_contract(contract: Any) -> bool:
    sym = str(getattr(contract, "symbol", "") or "").strip().upper()
    local_sym = str(getattr(contract, "localSymbol", "") or "").strip().upper()
    return sym in ("NQ", "MNQ") or local_sym.startswith(("NQ", "MNQ"))


def account_matches(account: str, row: Any) -> bool:
    if not account:
        return True
    acct = str(getattr(row, "account", "") or "")
    return (not acct) or acct == account
