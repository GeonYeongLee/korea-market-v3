"""CME symbol parsing helpers shared by IBKR broker/feed."""
from __future__ import annotations

import re
from datetime import date
from typing import Any

from v4.core.rules.cme_futures import CmeFuturesPolicy

_POLICY = CmeFuturesPolicy()
_MONTH_CODE_MAP = {"H": "03", "M": "06", "U": "09", "Z": "12"}
_MONTH_NUM_TO_CODE = {v: k for k, v in _MONTH_CODE_MAP.items()}
_CME_SYM_RE = re.compile(r"^(MNQ|NQ)([HMUZ])(\d{1,2})$", re.IGNORECASE)


def _near_year(digit: int) -> int:
    base = date.today().year
    decade = (base // 10) * 10
    yr = decade + digit
    return yr + 10 if yr < base - 2 else yr


def parse_cme_symbol(symbol: str) -> tuple[str, str]:
    clean = symbol.strip().upper()
    m = _CME_SYM_RE.match(clean)
    if m:
        root = m.group(1)
        year = 2000 + int(m.group(3)) if len(m.group(3)) == 2 else _near_year(int(m.group(3)))
        return root, f"{year}{_MONTH_CODE_MAP[m.group(2)]}"
    root = "MNQ" if clean.startswith("MNQ") else "NQ"
    _, ym = _POLICY.resolve_front_month(root, as_of=date.today(), year_digits=1)
    return root, ym


def contract_to_symbol(contract: Any) -> str:
    local_sym = str(getattr(contract, "localSymbol", "") or "").strip()
    if local_sym:
        return local_sym
    root = str(getattr(contract, "symbol", "") or "NQ").strip().upper()
    ym = str(getattr(contract, "lastTradeDateOrContractMonth", "") or "").strip()
    if len(ym) >= 6:
        code = _MONTH_NUM_TO_CODE.get(ym[4:6], "")
        if code:
            return f"{root}{code}{ym[3]}"
    sym, _ = _POLICY.resolve_front_month(root, as_of=date.today(), year_digits=1)
    return sym
