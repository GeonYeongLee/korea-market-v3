"""
Single Source of Truth (SSOT) for KIS Market Venue & TR-ID Routing (KRX vs NXT/SOR).
"""
from __future__ import annotations

from typing import Optional, Set, Tuple

from core.krx_symbols import load_nxt_symbol_set


class KisVenueResolver:
    """Centralizes KRX vs Nextrade (NXT) venue, WS TR-ID, order exchange, and bar routing."""

    def __init__(self, nxt_symbols: Optional[Set[str]] = None) -> None:
        self.has_nxt_metadata: bool = nxt_symbols is not None
        self.nxt_symbols: Set[str] = {
            str(s).strip() for s in (nxt_symbols or set()) if str(s).strip()
        }

    @classmethod
    def from_config(
        cls,
        venue: Optional[KisVenueResolver] = None,
        nxt_symbols: Optional[Set[str]] = None,
        nxt_file: Optional[str] = "data/metadata/nxt_symbols.json",
    ) -> KisVenueResolver:
        """Returns `venue` if supplied; otherwise resolves NXT symbols from explicit set or metadata file."""
        if venue is not None:
            return venue
        resolved = nxt_symbols if nxt_symbols is not None else load_nxt_symbol_set(nxt_file)
        return cls(resolved)

    def is_nxt(self, symbol: str) -> bool:
        """Returns True if `symbol` is eligible for Nextrade (NXT) integrated routing."""
        return str(symbol).strip() in self.nxt_symbols

    def is_nxt_or_none(self, symbol: str) -> Optional[bool]:
        """Returns `is_nxt(symbol)` when metadata is available, else `None`."""
        return self.is_nxt(symbol) if self.has_nxt_metadata else None

    def ws_tr_id(self, symbol: str) -> str:
        """Returns `H0UNCNT0` for NXT-eligible symbols, else `H0STCNT0`."""
        return "H0UNCNT0" if self.is_nxt(symbol) else "H0STCNT0"

    def order_exchange(self, symbol: str) -> str:
        """Returns `SOR` for NXT-eligible symbols, else `KRX`."""
        return "SOR" if self.is_nxt(symbol) else "KRX"

    def minute_bar_divs(self, symbol: str) -> Tuple[str, ...]:
        """Returns ordered minute-bar market division codes: `('UN', 'J')` for NXT, else `('J', 'UN')`."""
        return ("UN", "J") if self.is_nxt(symbol) else ("J", "UN")
