"""
Anchor Close Entry (15:20~15:29 KRX Closing Call Auction) for Korea Market v4.
Pure synchronous, zero I/O, KRX tick compliant, and zero 15:30 lookahead.
"""

from __future__ import annotations

from datetime import date, datetime, time, timedelta
from typing import Any

from core.krx_ticks import round_to_krx_tick
from v4.interfaces import IEntryComponent
from v4.models import (
    EntrySignal,
    MinuteBar,
    OrderType,
    ScreenerCandidate,
    SymbolFeatures,
    TickEvent,
)


class AnchorCloseEntryV4(IEntryComponent):
    """Submits +1.0% collar-capped LIMIT BUY orders into KRX closing auction (15:20~15:29)."""

    name: str = "anchor_close_entry"

    def __init__(
        self,
        collar_cap_pct: float = 0.010,
        target_notional: float = 10_000_000.0,
        fixed_notional_krw: float = 5_000_000.0,
        start_time: time = time(15, 20),
        end_time: time = time(15, 29),
    ) -> None:
        self.collar_cap_pct = float(collar_cap_pct)
        self.target_notional = float(target_notional)
        self.fixed_notional_krw = float(fixed_notional_krw)
        self.base_start_time = start_time
        self.base_end_time = end_time
        self.start_time = start_time
        self.end_time = end_time
        self._entered_symbols_today: set[str] = set()
        self._day_open_prices: dict[str, float] = {}
        self._features: dict[str, SymbolFeatures] = {}
        self._auction_disabled_today: bool = False

    def on_day_open(
        self,
        current_date: date,
        features: dict[str, SymbolFeatures] | None = None,
        market_open_time: time = time(9, 0),
        market_close_time: time = time(15, 30),
    ) -> None:
        self._entered_symbols_today.clear()
        self._day_open_prices.clear()
        self._features = dict(features) if features else {}
        self._auction_disabled_today = market_close_time < time(15, 20)
        if self._auction_disabled_today:
            self.start_time = time(23, 59)
            self.end_time = time(23, 59)
        elif market_close_time > time(15, 30):
            ref = datetime.combine(date(2000, 1, 1), market_close_time)
            self.start_time = (ref - timedelta(minutes=10)).time()
            self.end_time = (ref - timedelta(minutes=1)).time()
        else:
            self.start_time = self.base_start_time
            self.end_time = min(self.base_end_time, market_close_time)

    def register_day_open(self, symbol: str, price: float) -> None:
        if price > 0.0 and symbol not in self._day_open_prices:
            self._day_open_prices[symbol] = price

    def resolve_slot_notional(
        self, selected_count: int, effective_capital: float, default_slot_notional: float
    ) -> float:
        """Dynamic split across selected symbols (full 10M on 1 pick, 5M x 2 on 2 picks)."""
        cap = max(0.0, float(effective_capital))
        if selected_count <= 0:
            return max(0.0, min(float(self.fixed_notional_krw), cap))
        return cap / float(selected_count)

    def rollback_entered_symbol(self, symbol: str) -> None:
        self._entered_symbols_today.discard(symbol)

    def evaluate_screener_entry(
        self,
        cand: ScreenerCandidate,
        dt: datetime,
        *,
        slot_notional: float | None = None,
    ) -> EntrySignal | None:
        """Builds a KRX closing-auction LIMIT BUY signal strictly from <= 15:19 reference price."""
        eff_notional = (
            float(slot_notional)
            if (slot_notional is not None and slot_notional > 0.0)
            else self.target_notional
        )
        if self._auction_disabled_today or eff_notional <= 0.0:
            return None
        if cand.symbol in self._entered_symbols_today:
            return None
        t = dt.time()
        if t < self.start_time or t > self.end_time:
            return None
        ref_price = float(cand.current_price)
        if ref_price <= 0.0 or cand.day_open <= 0.0:
            return None

        trigger_price = float(round_to_krx_tick(ref_price, side="BUY", round_mode="ceil"))
        raw_collar = ref_price * (1.0 + self.collar_cap_pct)
        collar_cap_price = float(
            max(trigger_price, round_to_krx_tick(raw_collar, side="BUY", round_mode="floor"))
        )
        if trigger_price <= 0.0 or collar_cap_price <= 0.0:
            return None

        # Statutory daily upper-limit guard: KRX rejects any order priced above
        # the tick-floored limit prev_close * 1.30 (KIS APBK0406). The scanner's
        # +28% change cap is only a proxy -- near the top of the range the +1%
        # collar still exceeds the legal limit, so judge per candidate here.
        prev_close = float(cand.prev_close)
        if prev_close > 0.0:
            upper_limit = float(
                round_to_krx_tick(prev_close * 1.30, side="BUY", round_mode="floor")
            )
            if collar_cap_price > upper_limit:
                return None

        self._entered_symbols_today.add(cand.symbol)
        feat = self._features.get(cand.symbol)
        is_nxt = (
            bool(cand.is_nxt_eligible)
            if cand.is_nxt_eligible is not None
            else (
                bool(feat.is_nxt_eligible) if feat and feat.is_nxt_eligible is not None else False
            )
        )
        meta: dict[str, Any] = {
            "trigger_price": trigger_price,
            "collar_cap_price": collar_cap_price,
            "is_nxt_eligible": is_nxt,
            "score_alpha1": cand.score,
            "to_rank": cand.turnover_rank,
            "ratio_60d": cand.ratio_60d,
            "tier": cand.tier,
            "regime": cand.metadata.get("regime", ""),
            "ref_bar": {
                "open": cand.day_open,
                "high": cand.day_high,
                "low": cand.day_low,
                "close": ref_price,
                "dt": dt.isoformat(),
            },
        }
        if slot_notional is not None and slot_notional > 0.0:
            meta["slot_notional_override"] = eff_notional
        return EntrySignal(
            symbol=cand.symbol,
            dt=dt,
            trigger_price=trigger_price,
            collar_cap_price=collar_cap_price,
            target_notional=eff_notional,
            reason="AUCTION_CLOSE_BETTING",
            order_type=OrderType.LIMIT,
            exchange="KRX",
            is_auction=True,
            metadata=meta,
        )

    def evaluate_entry(
        self,
        symbol: str,
        bar: MinuteBar | None = None,
        tick: TickEvent | None = None,
        context_state: dict[str, Any] | None = None,
    ) -> EntrySignal | None:
        """Bar/Tick fallback entrypoint for screener-less direct unit evaluation."""
        if bar is None and tick is None:
            return None
        dt = tick.dt if tick is not None else bar.dt
        price = tick.price if tick is not None else bar.open
        day_open = (
            (context_state or {}).get("day_open")
            or self._day_open_prices.get(symbol)
            or (bar.open if bar is not None else price)
        )
        cand = ScreenerCandidate(
            symbol=symbol,
            as_of=dt,
            day_open=float(day_open or 0.0),
            day_high=bar.high if bar is not None else float(price),
            day_low=bar.low if bar is not None else float(price),
            current_price=float(price),
            is_nxt_eligible=bool((context_state or {}).get("is_nxt_eligible", False)),
        )
        return self.evaluate_screener_entry(cand, dt)
