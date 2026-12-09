"""
Shared KRX Common-Stock Universe Filter.
Identical logic used by both BacktestScreenerAdapter and KisScreenerAdapter to prevent parity drift.
"""

from __future__ import annotations

_EXCLUDED_SUBSTRINGS = ("스팩", "ETF", "ETN", "인버스", "레버리지")
_EXCLUDED_PREFIXES = (
    "KODEX",
    "TIGER",
    "KBSTAR",
    "ACE",
    "RISE",
    "SOL",
    "ARIRANG",
    "HANARO",
    "PLUS",
    "TIMEFOLIO",
    "KOSEF",
    "KIWOOM",
    "WON",
    "KOACT",
)
_PREFERRED_SUFFIXES = ("우B", "우C", "우(전환)")


def is_valid_krx_common_stock(symbol: str, name: str = "") -> bool:
    """
    Validates KRX listed common stock without false-positives on '우'/'리츠'/'PLUS' inside normal
    company names (e.g. 대우건설, 성우, 메리츠금융지주, YG PLUS are preserved).
    """
    sym = str(symbol).strip()
    if len(sym) != 6 or not sym.isdigit() or sym[-1] != "0":
        return False
    clean_name = str(name or "").strip()
    if clean_name:
        if clean_name.endswith(_PREFERRED_SUFFIXES):
            return False
        if "리츠" in clean_name and "메리츠" not in clean_name and "블리츠" not in clean_name:
            return False
        upper_name = clean_name.upper()
        if any(kw in upper_name for kw in _EXCLUDED_SUBSTRINGS):
            return False
        if any(upper_name == p or upper_name.startswith(p + " ") for p in _EXCLUDED_PREFIXES):
            return False
    return True
