"""Internal KIS Market Venue & TR-ID Routing Resolver (KRX vs NXT/SOR)."""
from __future__ import annotations

from typing import Optional, Set, Tuple

from v4.adapters.common.krx_symbols import load_nxt_symbol_set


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
        venue: Optional["KisVenueResolver"] = None,
        nxt_symbols: Optional[Set[str]] = None,
        nxt_file: Optional[str] = "data/metadata/nxt_symbols.json",
    ) -> "KisVenueResolver":
        if venue is not None:
            return venue
        resolved = nxt_symbols if nxt_symbols is not None else load_nxt_symbol_set(nxt_file)
        return cls(resolved)

    def update_nxt(self, symbol: str, is_nxt: bool) -> None:
        sym = str(symbol).strip()
        if not sym:
            return
        self.has_nxt_metadata = True
        if is_nxt:
            self.nxt_symbols.add(sym)
        else:
            self.nxt_symbols.discard(sym)

    def is_nxt(self, symbol: str) -> bool:
        return str(symbol).strip() in self.nxt_symbols

    def is_nxt_or_none(self, symbol: str) -> Optional[bool]:
        return self.is_nxt(symbol) if self.has_nxt_metadata else None

    def ws_tr_id(self, symbol: str) -> str:
        return "H0UNCNT0" if self.is_nxt(symbol) else "H0STCNT0"

    def order_exchange(self, symbol: str, *, env: str = "live") -> str:
        if env == "paper":
            return "KRX"
        return "SOR" if self.is_nxt(symbol) else "KRX"

    def minute_bar_divs(self, symbol: str) -> Tuple[str, ...]:
        return ("UN", "J") if self.is_nxt(symbol) else ("J", "UN")
