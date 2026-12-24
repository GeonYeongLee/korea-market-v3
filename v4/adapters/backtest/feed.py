"""
Synthetic Tick Realtime Feed Adapter for Korea Market v4 Backtesting.
Implements `IRealtimeFeedPort` by driving `BacktestConditionSearchAdapter`,
emitting `MinutePulseEvent` -> ticks -> bar closes in time and symbol order.
"""

from __future__ import annotations

from abc import ABC, abstractmethod
from collections import OrderedDict
from collections.abc import AsyncIterator, Callable
from datetime import date, datetime, time, timedelta
from pathlib import Path

from v4.adapters.backtest.condition_emulator import BacktestConditionSearchAdapter
from v4.adapters.backtest.parquet_loader import (
    CurrentDayStore,
    list_trading_dates,
    parse_date_arg,
    resolve_data_dir,
)
from v4.interfaces import IRealtimeFeedPort
from v4.market_models import shift_from_0900
from v4.models import MarketEvent, MinuteBar, MinutePulseEvent


class _ReplayScheduler(IRealtimeFeedPort, ABC):
    """Unified event pump streaming parquet 1m bars as `MinutePulseEvent` + `BarCloseEvent`."""

    def __init__(
        self,
        data_dir: str | None = None,
        start_date: date | str | None = None,
        end_date: date | str | None = None,
        condition_emulator: BacktestConditionSearchAdapter | None = None,
        day_store: CurrentDayStore | None = None,
        symbols: set[str] | None = None,
        max_subscriptions: int | None = None,
        protected_symbols_fn: Callable[[], set[str]] | None = None,
        should_continue_day_fn: Callable[[datetime], bool] | None = None,
        scan_cutoff_time: time = time(9, 20),
        shift_scan_cutoff: bool = True,
        enable_premarket: bool = False,
        preserve_protected_across_days: bool = False,
        close_price_fallback_fn: Callable[[date, str], float] | None = None,
        preopen_scan_time: time | None = None,
    ) -> None:
        self.data_dir = resolve_data_dir(data_dir)
        self.start_date = parse_date_arg(start_date)
        self.end_date = parse_date_arg(end_date)
        self.condition_emulator = condition_emulator
        self.day_store = day_store or (
            condition_emulator.day_store if condition_emulator else CurrentDayStore()
        )
        self.symbols = set(symbols) if symbols else None
        self.max_subscriptions = max_subscriptions
        self.protected_symbols_fn = protected_symbols_fn
        self.should_continue_day_fn = should_continue_day_fn
        self.scan_cutoff_time = scan_cutoff_time
        self.shift_scan_cutoff = shift_scan_cutoff
        self.enable_premarket = bool(enable_premarket)
        self.preserve_protected_across_days = bool(preserve_protected_across_days)
        self.close_price_fallback_fn = close_price_fallback_fn
        self.preopen_scan_time = preopen_scan_time

        self._subscriptions: OrderedDict[str, bool | None] = OrderedDict()
        self._stopped: bool = False
        self._last_streamed_date: date | None = None

    async def start(self) -> None:
        self._stopped = False
        self._last_streamed_date = None

    async def stop(self) -> None:
        self._stopped = True
        self._subscriptions.clear()

    async def subscribe(self, symbol: str, is_nxt: bool | None = None) -> bool:
        if symbol in self._subscriptions:
            if is_nxt is not None:
                self._subscriptions[symbol] = is_nxt
            return True

        if (
            self.max_subscriptions is not None
            and len(self._subscriptions) >= self.max_subscriptions
        ):
            protected = (
                self.protected_symbols_fn() if self.protected_symbols_fn is not None else set()
            )
            evict_target: str | None = None
            for existing in self._subscriptions:
                if existing not in protected:
                    evict_target = existing
                    break
            if evict_target is None:
                return False
            del self._subscriptions[evict_target]

        self._subscriptions[symbol] = is_nxt
        return True

    async def unsubscribe(self, symbol: str) -> None:
        self._subscriptions.pop(symbol, None)

    def active_symbols(self) -> list[str]:
        return list(self._subscriptions.keys())

    @abstractmethod
    def _events_for_bar(
        self, day_idx: object, idx: int, cur_dt: datetime, bar: MinuteBar, is_pm_row: bool
    ) -> list[MarketEvent]:
        """Events emitted for one subscribed symbol-minute (hook for the tick feed subclass)."""
        raise NotImplementedError

    def _day_start_time(self, m_open: time, has_carried: bool) -> time:
        start_t = (
            time(8, 0)
            if (self.enable_premarket and m_open == time(9, 0) and has_carried)
            else m_open
        )
        if self.preopen_scan_time is not None and self.preopen_scan_time < m_open:
            return min(start_t, self.preopen_scan_time)
        return start_t

    async def stream_events(
        self, start_date: date | None = None, end_date: date | None = None
    ) -> AsyncIterator[MarketEvent]:
        eff_start = parse_date_arg(start_date) if start_date is not None else self.start_date
        eff_end = parse_date_arg(end_date) if end_date is not None else self.end_date
        dates = list_trading_dates(self.data_dir, eff_start, eff_end)

        for d in dates:
            if self._stopped:
                break
            if self._last_streamed_date is not None and d != self._last_streamed_date:
                if self.preserve_protected_across_days and self.protected_symbols_fn is not None:
                    protected = self.protected_symbols_fn()
                    for sym in list(self._subscriptions.keys()):
                        if sym not in protected:
                            self._subscriptions.pop(sym, None)
                else:
                    self._subscriptions.clear()
            self._last_streamed_date = d

            day_dir = str(Path(self.data_dir) / d.strftime("%Y%m%d"))
            day_idx = self.day_store.get_or_load(
                day_dir,
                d,
                symbols=self.symbols,
                include_premarket=self.enable_premarket,
            )
            if not day_idx.sorted_minutes:
                continue

            if self.condition_emulator is not None:
                await self.condition_emulator.prepare_day(d, day_idx)

            m_open = day_idx.market_open_time
            m_close = day_idx.market_close_time
            eff_scan_end = (
                shift_from_0900(self.scan_cutoff_time, m_open)
                if self.shift_scan_cutoff
                else self.scan_cutoff_time
            )
            close_auction_start = min(time(15, 20), m_close)
            has_carried = bool(self._subscriptions) or bool(
                self.protected_symbols_fn()
                if self.preserve_protected_across_days and self.protected_symbols_fn
                else False
            )
            start_t = self._day_start_time(m_open, has_carried)

            cur_dt = datetime.combine(d, start_t)
            end_dt = datetime.combine(d, m_close)
            emitted_any = False
            last_reg_close: dict[str, float] = {}

            while cur_dt <= end_dt:
                if self._stopped:
                    break
                if (
                    emitted_any
                    and self.should_continue_day_fn is not None
                    and not self.should_continue_day_fn(cur_dt)
                ):
                    break

                if self.condition_emulator is not None:
                    self.condition_emulator.advance_minute(day_idx, cur_dt - timedelta(minutes=1))

                cur_t = cur_dt.time()
                in_preopen_scan = (
                    self.preopen_scan_time is not None
                    and self.preopen_scan_time <= cur_t < m_open
                )
                in_scan = m_open <= cur_t <= eff_scan_end
                has_active = bool(self._subscriptions)
                in_auction = cur_t >= close_auction_start
                is_end = cur_t >= m_close

                if in_preopen_scan or in_scan or has_active or in_auction:
                    emitted_any = True
                    yield MinutePulseEvent(
                        dt=cur_dt, is_minute_boundary=True, is_session_end=is_end
                    )

                if self._subscriptions:
                    events: list[MarketEvent] = []
                    emitted_close_syms: set[str] = set()
                    start_i, end_i = day_idx.get_minute_range(cur_dt)
                    for idx in range(start_i, end_i):
                        sym = day_idx.syms[idx]
                        if sym not in self._subscriptions:
                            continue
                        is_pm_row = day_idx.is_pms[idx] or day_idx.dts[idx].time() < m_open
                        if is_pm_row and not self.enable_premarket:
                            continue
                        emitted_any = True
                        emitted_close_syms.add(sym)
                        b = day_idx.bar(idx)
                        if not is_pm_row and b.close > 0.0:
                            last_reg_close[sym] = b.close
                        events.extend(self._events_for_bar(day_idx, idx, cur_dt, b, is_pm_row))
                    if (
                        is_end
                        and cur_t >= time(15, 29)
                        and self.close_price_fallback_fn is not None
                    ):
                        for sym in list(self._subscriptions):
                            if sym in emitted_close_syms:
                                continue
                            cp = float(self.close_price_fallback_fn(d, sym) or 0.0)
                            last_cp = last_reg_close.get(sym, 0.0)
                            if cp > 0.0 and (last_cp <= 0.0 or 0.69 <= (cp / last_cp) <= 1.31):
                                emitted_any = True
                                fb_bar = MinuteBar(
                                    symbol=sym,
                                    dt=cur_dt,
                                    open=cp,
                                    high=cp,
                                    low=cp,
                                    close=cp,
                                    volume=1,
                                    turnover=cp,
                                    source="daily_close_auction_fallback",
                                )
                                events.extend(
                                    self._events_for_bar(day_idx, end_i, cur_dt, fb_bar, False)
                                )
                    for event in sorted(events, key=lambda item: (item.dt, item.symbol)):
                        if event.symbol in self._subscriptions:
                            yield event

                cur_dt += timedelta(minutes=1)
