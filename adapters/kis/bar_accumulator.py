"""
Quiet-Bar Wall-Clock 1-Minute Bar Accumulator for KIS Live WebSocket Feed.
Builds 1-minute bars from live ticks and flushes quiet bars at `M+1:00.1`.
"""

from __future__ import annotations

from collections import deque
from dataclasses import dataclass
from datetime import datetime, time, timedelta

from engine.models import BarCloseEvent, MinuteBar, TickEvent


@dataclass(slots=True)
class _FormingBarState:
    symbol: str
    bar_dt: datetime
    open: float
    high: float
    low: float
    close: float
    volume: int
    turnover: float
    cum_turnover: float
    vwap: float
    tr_id: str = ""


class BarAccumulator:
    """Builds 1-minute bars from live ticks and flushes quiet bars at `M+1:00.1`."""

    def __init__(self, market_open_time: time = time(9, 0)) -> None:
        self.market_open_time = market_open_time
        self._bars: dict[str, _FormingBarState] = {}
        self._recent_offsets: deque[float] = deque(maxlen=20)

    @property
    def clock_offset_sec(self) -> float:
        return max(self._recent_offsets) if self._recent_offsets else 0.0

    def _to_event(self, st: _FormingBarState) -> BarCloseEvent:
        bar = MinuteBar(
            symbol=st.symbol,
            dt=st.bar_dt,
            open=st.open,
            high=st.high,
            low=st.low,
            close=st.close,
            volume=st.volume,
            turnover=st.turnover if st.turnover > 0.0 else float(st.close * st.volume),
            vwap=st.vwap if st.vwap > 0.0 else st.close,
            cum_turnover=st.cum_turnover,
            is_premarket=(st.bar_dt.time() < self.market_open_time),
            source=("kis_ws_un" if st.tr_id == "H0UNCNT0" else "kis_ws_j"),
        )
        return BarCloseEvent(symbol=st.symbol, dt=st.bar_dt, bar=bar)

    def on_tick(self, tick: TickEvent, wall_dt: datetime | None = None) -> BarCloseEvent | None:
        """Updates forming bar for `tick.symbol`; returns `BarCloseEvent` on minute rollover."""
        if wall_dt is not None:
            delta = (tick.dt - wall_dt).total_seconds()
            if abs(delta) <= 60.0:
                self._recent_offsets.append(delta)
        tick_min = tick.dt.replace(second=0, microsecond=0)
        st = self._bars.get(tick.symbol)
        closed: BarCloseEvent | None = None

        if st is not None:
            if tick_min < st.bar_dt:
                return None
            if st.bar_dt != tick_min:
                closed = self._to_event(st)
                st = None

        if st is None:
            self._bars[tick.symbol] = _FormingBarState(
                symbol=tick.symbol,
                bar_dt=tick_min,
                open=tick.price,
                high=tick.price,
                low=tick.price,
                close=tick.price,
                volume=tick.volume,
                turnover=tick.turnover,
                cum_turnover=tick.cum_turnover,
                vwap=tick.vwap or tick.price,
                tr_id=tick.tr_id,
            )
        else:
            st.high = max(st.high, tick.price)
            st.low = min(st.low, tick.price)
            st.close = tick.price
            st.volume += tick.volume
            st.turnover += tick.turnover
            st.cum_turnover = max(st.cum_turnover, tick.cum_turnover)
            if tick.vwap > 0.0:
                st.vwap = tick.vwap
        return closed

    def flush_expired(self, now_dt: datetime) -> list[BarCloseEvent]:
        """Flushes any forming bar whose minute `M` has reached `M+1:00.1`."""
        eff_now = (
            now_dt + timedelta(seconds=self.clock_offset_sec) if self._recent_offsets else now_dt
        )
        cur_min = eff_now.replace(second=0, microsecond=0)
        closed: list[BarCloseEvent] = []
        for sym in list(self._bars.keys()):
            st = self._bars[sym]
            if (
                st.bar_dt < cur_min
                and (eff_now - (st.bar_dt + timedelta(minutes=1))).total_seconds() >= 0.1
            ):
                closed.append(self._to_event(self._bars.pop(sym)))
        return closed

    def discard(self, symbol: str) -> None:
        self._bars.pop(symbol, None)
