"""
VCP Intraday Next-Bar Open Entry & Recovery Drawdown Guard for Korea Market v4.
Pure synchronous, zero I/O, zero Bar 0 lookahead: executes strictly on bar k+1
following scanner arming on bar k, with R7_20-style realized-PnL recovery throttle.
"""

from __future__ import annotations

from datetime import date, datetime, time
from typing import Any

from core.krx_ticks import round_to_krx_tick
from v4.interfaces import IEntryComponent
from v4.models import EntrySignal, MinuteBar, OrderType, SymbolFeatures, TickEvent


class VcpIntradayEntryV4(IEntryComponent):
    """Pure sync next-bar entry with 5M/slot base budget and G_4_6_8_95 recovery guard."""

    name: str = "VcpIntradayEntryV4"
    _GUARD_STEPS: tuple[tuple[float, float], ...] = (
        (-4.0, 0.75),
        (-6.0, 0.50),
        (-8.0, 0.30),
        (-9.5, 0.20),
    )

    def __init__(
        self,
        *,
        slot_notional: float = 5_000_000.0,
        initial_capital: float = 10_000_000.0,
        enable_recovery_guard: bool = True,
    ) -> None:
        self.base_slot_notional = float(slot_notional)
        self.initial_capital = float(initial_capital)
        self.enable_recovery_guard = bool(enable_recovery_guard)

        self.start_time: time = time(9, 30)
        self.end_time: time = time(14, 21)
        self._guard_equity: float = float(initial_capital)
        self._guard_peak: float = float(initial_capital)
        self.guard_multiplier: float = 1.0

        self._entered_symbols: set[str] = set()
        self._entered_slots: set[str] = set()
        self._symbol_slot: dict[str, str] = {}
        self._features: dict[str, SymbolFeatures] = {}

    @property
    def blocked_slots(self) -> set[str]:
        return set(self._entered_slots)

    def on_day_open(
        self,
        current_date: date,
        features: dict[str, SymbolFeatures] | None = None,
        market_open_time: time = time(9, 0),
        market_close_time: time = time(15, 30),
    ) -> None:
        _ = (current_date, market_open_time, market_close_time)
        self._entered_symbols.clear()
        self._entered_slots.clear()
        self._symbol_slot.clear()
        self._features = dict(features) if features else {}
        self._refresh_guard_multiplier()

    def _refresh_guard_multiplier(self) -> None:
        if not self.enable_recovery_guard or self._guard_peak <= 0.0:
            self.guard_multiplier = 1.0
            return
        dd_pct = (self._guard_equity - self._guard_peak) / self._guard_peak * 100.0
        mult = 1.0
        for thr, step_mult in self._GUARD_STEPS:
            if dd_pct <= thr:
                mult = step_mult
        self.guard_multiplier = max(0.20, mult)

    def record_realized_pnl(self, net_pnl: float) -> None:
        """Updates recovery throttle strictly from settled realized PnL (zero MTM lookahead)."""
        self._guard_equity += float(net_pnl)
        self._guard_peak = max(self._guard_peak, self._guard_equity)
        self._refresh_guard_multiplier()

    def rollback_entered_symbol(self, symbol: str) -> None:
        self._entered_symbols.discard(symbol)
        slot = self._symbol_slot.pop(symbol, None)
        if slot is not None:
            self._entered_slots.discard(slot)

    def evaluate_entry(
        self,
        symbol: str,
        bar: MinuteBar | None = None,
        tick: TickEvent | None = None,
        context_state: dict[str, Any] | None = None,
    ) -> EntrySignal | None:
        if symbol in self._entered_symbols or not context_state:
            return None
        slot_tag = context_state.get("vcp_slot")
        armed_dt = context_state.get("armed_dt")
        if not isinstance(slot_tag, str) or not isinstance(armed_dt, datetime):
            return None
        if slot_tag in self._entered_slots:
            return None

        if bar is not None:
            if bar.is_premarket or bar.volume <= 0 or bar.open <= 0.0:
                return None
            eval_dt = bar.dt
            diff_sec = (
                eval_dt.replace(second=0, microsecond=0) - armed_dt.replace(second=0, microsecond=0)
            ).total_seconds()
            if not (0.0 < diff_sec <= 60.0):
                return None
            open_px = float(bar.open)
        elif tick is not None:
            if tick.price <= 0.0:
                return None
            eval_dt = tick.dt
            diff_sec = (
                eval_dt.replace(second=0, microsecond=0) - armed_dt.replace(second=0, microsecond=0)
            ).total_seconds()
            if not (0.0 < diff_sec <= 60.0):
                return None
            open_px = float(tick.price)
        else:
            return None

        rounded = float(round_to_krx_tick(open_px, side="BUY", round_mode="floor"))
        if rounded <= 0.0:
            return None
        eff_notional = self.base_slot_notional * self.guard_multiplier
        feat = self._features.get(symbol)
        meta: dict[str, Any] = {
            "slot_notional_override": eff_notional,
            "vcp_slot": slot_tag,
            "guard_multiplier": self.guard_multiplier,
        }
        if feat is not None:
            meta["prior_atr20_pct"] = feat.prior_atr20_pct
            if feat.is_nxt_eligible is not None:
                meta["is_nxt_eligible"] = bool(feat.is_nxt_eligible)

        self._entered_symbols.add(symbol)
        self._entered_slots.add(slot_tag)
        self._symbol_slot[symbol] = slot_tag
        return EntrySignal(
            symbol=symbol,
            dt=eval_dt,
            trigger_price=open_px,
            collar_cap_price=rounded,
            target_notional=eff_notional,
            reason=f"VCP_{slot_tag}",
            metadata=meta,
            order_type=OrderType.MARKET,
        )
