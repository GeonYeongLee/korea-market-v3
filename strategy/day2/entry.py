"""
Day-2 Post-Limit-Up Opening Gap-Down Entry Component (v4 Lego Block).
Pure sync, Zero-I/O DIP compliant, single-fire with rollback (<= 300 lines).
"""

from __future__ import annotations

from datetime import date, datetime, time
from typing import Any

from core.krx_ticks import krx_upper_limit_price, round_to_krx_tick
from engine.interfaces import IEntryComponent
from engine.models import (
    EntrySignal,
    MinuteBar,
    OrderType,
    ScreenerCandidate,
    SymbolFeatures,
    TickEvent,
)


class Day2GapDownEntryV4(IEntryComponent):
    """
    Emits single-fire non-auction `MARKET` BUY signals at `09:15` using STATIC equal
    slot sizing (`default_slot_notional`, fixed simple interest).
    """

    name: str = "day2_gapdown_entry"

    def __init__(
        self,
        entry_time: time = time(9, 15),
        collar_cap_pct: float = 0.015,
    ) -> None:
        self.entry_time = entry_time
        self.start_time = entry_time
        self.end_time = entry_time
        self.collar_cap_pct = max(0.0, float(collar_cap_pct))
        self._entered_symbols: set[str] = set()

    def on_day_open(
        self,
        current_date: date,
        features: dict[str, SymbolFeatures] | None = None,
        market_open_time: time = time(9, 0),
        market_close_time: time = time(15, 30),
    ) -> None:
        _ = (current_date, features, market_open_time, market_close_time)
        self._entered_symbols.clear()

    def rollback_entered_symbol(self, symbol: str) -> None:
        self._entered_symbols.discard(symbol)

    def resolve_slot_notional(
        self, pick_count: int, effective_capital: float, default_slot_notional: float
    ) -> float:
        """STATIC equal slot sizing (e.g., 5M KRW per slot for 2 slots)."""
        _ = (pick_count, effective_capital)
        return float(default_slot_notional)

    def evaluate_entry(
        self,
        symbol: str,
        bar: MinuteBar | None = None,
        tick: TickEvent | None = None,
        context_state: dict[str, Any] | None = None,
    ) -> EntrySignal | None:
        _ = (symbol, bar, tick, context_state)
        return None

    def evaluate_screener_entry(
        self,
        cand: ScreenerCandidate,
        dt: datetime,
        slot_notional: float | None = None,
    ) -> EntrySignal | None:
        if cand.symbol in self._entered_symbols:
            return None
        if cand.current_price <= 0.0 or cand.prev_close <= 0.0:
            return None
        ul_px = krx_upper_limit_price(cand.prev_close)
        ref_px = float(round_to_krx_tick(cand.current_price, side="BUY", round_mode="ceil"))
        if ref_px <= 0.0 or ref_px >= ul_px:
            return None
        collar_px = max(
            ref_px,
            float(
                round_to_krx_tick(
                    ref_px * (1.0 + self.collar_cap_pct), side="BUY", round_mode="floor"
                )
            ),
        )
        collar_px = min(collar_px, ul_px)
        self._entered_symbols.add(cand.symbol)

        meta: dict[str, Any] = {
            "prev_day_change_pct": cand.metadata.get("prev_day_change_pct", 0.0),
            "prev_day_turnover": cand.metadata.get("prev_day_turnover", 0.0),
            "opening_gap": cand.metadata.get("opening_gap", 0.0),
            "mkt_med": cand.metadata.get("mkt_med", 0.0),
        }
        if cand.is_nxt_eligible is not None:
            meta["is_nxt_eligible"] = bool(cand.is_nxt_eligible)
        if slot_notional is not None and slot_notional > 0.0:
            meta["slot_notional_override"] = float(slot_notional)

        return EntrySignal(
            symbol=cand.symbol,
            dt=dt,
            trigger_price=ref_px,
            collar_cap_price=collar_px,
            reason="DAY2_GAPDOWN_MR",
            order_type=OrderType.MARKET,
            exchange="",
            is_auction=False,
            metadata=meta,
        )
