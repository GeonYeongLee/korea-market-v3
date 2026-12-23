"""
Synthetic-tick Realtime Feed Adapter for Korea Market v4 Backtesting (`--feed tick`).

Same subscribe/unsubscribe semantics, `(dt, symbol)` ordering and
`MinutePulseEvent` behaviour as `_ReplayScheduler`; for every subscribed symbol-minute it
emits the synthetic `TickEvent`s of that bar (`tick_synth`) and then the `BarCloseEvent`
after the last tick (same order as the live `BarAccumulator`).
"""

from __future__ import annotations

from bisect import bisect_left
from datetime import date, datetime, timedelta
from typing import Any

from v4.adapters.backtest.feed import _ReplayScheduler
from v4.adapters.backtest.parquet_loader import DayBarIndex
from v4.adapters.backtest.tick_synth import MODE_TO_PATH, synthesize_ticks
from v4.models import BarCloseEvent, ExecutionMode, MarketEvent, MinuteBar


class _SymbolDayStats:
    """Causal per-symbol regular-session stats (`day_open`, prefix-min of lows)."""

    __slots__ = ("day_open", "prefix_low", "rows")

    def __init__(self) -> None:
        self.rows: list[int] = []
        self.prefix_low: list[float] = []
        self.day_open: float = 0.0


class BacktestTickFeed(_ReplayScheduler):
    """Backtest feed that expands each subscribed 1m bar into synthetic ticks."""

    def __init__(
        self, *args: Any, execution_mode: ExecutionMode = "pessimistic", **kwargs: Any
    ) -> None:
        super().__init__(*args, **kwargs)
        self.path: str = MODE_TO_PATH[execution_mode]
        self.tick_count: int = 0
        self._stats_day: date | None = None
        self._stats: dict[str, _SymbolDayStats] = {}
        self._rows_by_sym: dict[str, list[int]] | None = None

    def _symbol_stats(self, day_idx: DayBarIndex, sym: str) -> _SymbolDayStats:
        if self._stats_day != day_idx.trade_date:
            self._stats_day = day_idx.trade_date
            self._stats = {}
            rows_by_sym: dict[str, list[int]] = {}
            m_open = day_idx.market_open_time
            for i, s in enumerate(day_idx.syms):
                if not day_idx.is_pms[i] and day_idx.dts[i].time() >= m_open:
                    rows_by_sym.setdefault(s, []).append(i)
            self._rows_by_sym = rows_by_sym
        st = self._stats.get(sym)
        if st is None:
            st = _SymbolDayStats()
            low = 0.0
            for i in (self._rows_by_sym or {}).get(sym, []):
                if day_idx.vols[i] <= 0 or day_idx.closes[i] <= 0.0:
                    continue
                if st.day_open <= 0.0:
                    st.day_open = day_idx.opens[i]
                lo = day_idx.lows[i]
                low = lo if low <= 0.0 else min(low, lo)
                st.rows.append(i)
                st.prefix_low.append(low)
            self._stats[sym] = st
        return st

    def _events_for_bar(
        self, day_idx: Any, idx: int, cur_dt: datetime, bar: MinuteBar, is_pm_row: bool
    ) -> list[MarketEvent]:
        events: list[MarketEvent] = []
        if bar.volume > 0 and (not is_pm_row or self.enable_premarket):
            if is_pm_row:
                ticks = synthesize_ticks(bar, self.path, day_open=0.0, prior_day_low=0.0)
            else:
                st = self._symbol_stats(day_idx, bar.symbol)
                pos = bisect_left(st.rows, idx)
                prior_low = st.prefix_low[pos - 1] if pos > 0 else 0.0
                ticks = synthesize_ticks(
                    bar, self.path, day_open=st.day_open, prior_day_low=prior_low
                )
            self.tick_count += len(ticks)
            events.extend(ticks)
        events.append(
            BarCloseEvent(
                symbol=bar.symbol, dt=cur_dt + timedelta(seconds=59, microseconds=999999), bar=bar
            )
        )
        return events
