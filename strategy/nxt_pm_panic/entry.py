"""
NXT Premarket Open-Panic Mean-Reversion Entry Component (v4 Lego Block).
Emits single-fire `OrderType.LIMIT` BUY on `exchange="NXT"` with a tight protective collar
(`0.2%`) matching KIS NXT order requirements and guarding premarket spreads.
Pure sync, Zero-I/O DIP compliant (<= 300 lines).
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


class NxtPmPanicEntryV4(IEntryComponent):
    """Single-fire `LIMIT` BUY on `NXT` at `08:02` with tight `buy_collar_pct`."""

    name: str = "nxt_pm_panic_entry"

    def __init__(
        self,
        entry_time: time = time(8, 2),
        buy_collar_pct: float = 0.002,
    ) -> None:
        self.entry_time = entry_time
        self.start_time = entry_time
        self.end_time = entry_time
        self.buy_collar_pct = max(0.0, float(buy_collar_pct))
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
                    ref_px * (1.0 + self.buy_collar_pct), side="BUY", round_mode="floor"
                )
            ),
        )
        collar_px = min(collar_px, ul_px)
        self._entered_symbols.add(cand.symbol)

        meta: dict[str, Any] = {
            "pm_gap": cand.metadata.get("pm_gap", 0.0),
            "pm_turnover": cand.metadata.get("pm_turnover", cand.turnover),
            "is_nxt_eligible": True,
        }
        if slot_notional is not None and slot_notional > 0.0:
            meta["slot_notional_override"] = float(slot_notional)

        return EntrySignal(
            symbol=cand.symbol,
            dt=dt,
            trigger_price=ref_px,
            collar_cap_price=collar_px,
            reason="NXT_PM_PANIC_MR",
            order_type=OrderType.LIMIT,
            exchange="NXT",
            is_auction=False,
            metadata=meta,
        )
