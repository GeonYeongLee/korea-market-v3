"""
Deterministic Parquet/DataFrame Historical Replay Feed (`IFuturesFeedPort`).

Streams local OHLCV 1-minute bars into `NqLiveTradingRunner` using the exact same
`BarCloseEvent` / `MinuteBar` / `fetch_warmup_bars` contract as live IBKR TWS feeds,
enabling zero-divergence event-replay backtesting without touching paid APIs.
"""
from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator, Mapping
from datetime import date, datetime
from pathlib import Path
from typing import Any
from zoneinfo import ZoneInfo

import pandas as pd

from v4.core.models import BarCloseEvent, MarketEvent, MinuteBar
from v4.core.ports.feed import IContractRollableFeed


def _normalize_replay_df(df: pd.DataFrame, tz: str) -> pd.DataFrame:
    if df.empty:
        return df.copy()
    work = df.copy()
    if not isinstance(work.index, pd.DatetimeIndex):
        for col in ("dt", "datetime", "timestamp", "ts"):
            if col in work.columns:
                work.index = pd.to_datetime(work[col])
                break
        else:
            work.index = pd.to_datetime(work.index)
    target_tz = ZoneInfo(tz)
    if work.index.tz is None:
        work.index = work.index.tz_localize(target_tz)
    else:
        work.index = work.index.tz_convert(target_tz)
    return work.sort_index()


class ParquetReplayFeed(IContractRollableFeed):
    """Historical local DataFrame/Parquet feed implementing `IContractRollableFeed`."""

    def __init__(
        self,
        df: pd.DataFrame | None = None,
        *,
        parquet_path: str | Path | None = None,
        symbol_root: str = "NQ",
        start_date: date | None = None,
        end_date: date | None = None,
        warmup_bars_count: int = 0,
        tz: str = "US/Eastern",
        contract_month: str | None = None,
    ) -> None:
        if df is None and parquet_path is None:
            raise ValueError("ParquetReplayFeed requires either `df` or `parquet_path`.")
        raw_df = df if df is not None else pd.read_parquet(Path(parquet_path))  # type: ignore[arg-type]
        self.symbol_root = str(symbol_root)
        self.tz = str(tz)
        self.start_date = start_date
        self.end_date = end_date
        self.warmup_bars_count = max(0, int(warmup_bars_count))
        self.contract_month = contract_month
        self._pinned_contracts = {}

        self._df = _normalize_replay_df(raw_df, self.tz)
        self._subscribed: list[str] = [self.symbol_root]
        self._stop_requested: bool = False

    def set_date_range(
        self,
        start_date: date | None = None,
        end_date: date | None = None,
    ) -> None:
        self.start_date = start_date
        self.end_date = end_date

    def supports_rollover_rewarm(self) -> bool:
        return False

    async def start(self) -> None:
        self._stop_requested = False

    async def stop(self) -> None:
        self._stop_requested = True

    def request_stop(self) -> None:
        self._stop_requested = True

    async def subscribe(self, symbol: str, venue_hint: Mapping[str, Any] | None = None) -> bool:
        if symbol not in self._subscribed:
            self._subscribed.append(symbol)
        return True

    async def unsubscribe(self, symbol: str) -> None:
        self._subscribed = [s for s in self._subscribed if s != symbol]

    def active_symbols(self) -> list[str]:
        return list(self._subscribed)

    def pin_contract(self, symbol_root: str, contract_month: str) -> None:
        self._pinned_contracts[symbol_root] = contract_month
        if symbol_root == self.symbol_root:
            self.contract_month = contract_month

    def unpin_contract(self, symbol_root: str) -> None:
        self._pinned_contracts.pop(symbol_root, None)
        if symbol_root == self.symbol_root:
            self.contract_month = None

    async def refresh_contract_if_rolled(self, as_of: date | None = None) -> list[str]:
        return []

    async def fetch_history(
        self, symbol: str, lookback_bars: int, bar_interval: str = "1m",
        as_of: date | None = None,
    ) -> list[MinuteBar]:
        return await self.fetch_warmup_bars(lookback_bars=lookback_bars, as_of=as_of)

    def _rows_to_bars(self, frame: pd.DataFrame) -> list[MinuteBar]:
        if frame.empty:
            return []
        opens = frame["open"].astype(float).tolist()
        highs = frame["high"].astype(float).tolist()
        lows = frame["low"].astype(float).tolist()
        closes = frame["close"].astype(float).tolist()
        vols = frame["volume"].fillna(0).astype(float).tolist() if "volume" in frame.columns else [0.0] * len(frame)
        bars: list[MinuteBar] = []
        sym = self.symbol_root
        for idx, o, h, l, c, v in zip(frame.index, opens, highs, lows, closes, vols):
            dt_py: datetime = idx.to_pydatetime()
            bars.append(
                MinuteBar(
                    symbol=sym,
                    dt=dt_py,
                    open=o,
                    high=h,
                    low=l,
                    close=c,
                    volume=int(round(v)),
                    source="PARQUET_REPLAY",
                )
            )
        return bars

    def _bounded_end_df(self, end_date: date | None) -> pd.DataFrame:
        if end_date is None or self._df.empty:
            return self._df
        return self._df[self._df.index.date <= end_date]

    async def fetch_warmup_bars(
        self, duration_str: str = "35 D", max_chunk_days: int = 2,
        *, lookback_bars: int | None = None, as_of: date | None = None,
    ) -> list[MinuteBar]:
        eff_end = as_of if as_of is not None else self.end_date
        base = self._bounded_end_df(eff_end)
        if base.empty:
            return []
        if as_of is not None:
            base = base[base.index.date <= as_of]
        if lookback_bars is not None:
            if self.start_date is not None and as_of is None:
                return self._rows_to_bars(base[base.index.date < self.start_date].tail(max(0, int(lookback_bars))))
            if as_of is None and self.warmup_bars_count > 0:
                return self._rows_to_bars(base.iloc[: min(int(lookback_bars), self.warmup_bars_count)])
            return self._rows_to_bars(base.tail(max(0, int(lookback_bars))))
        if self.start_date is not None:
            warm_df = base[base.index.date < self.start_date]
            if self.warmup_bars_count > 0:
                warm_df = warm_df.tail(self.warmup_bars_count)
            return self._rows_to_bars(warm_df)
        if self.warmup_bars_count > 0:
            return self._rows_to_bars(base.iloc[: self.warmup_bars_count])
        return []

    async def stream_events(
        self, start_date: date | None = None, end_date: date | None = None
    ) -> AsyncIterator[MarketEvent]:
        if self._df.empty:
            return
        eff_start = start_date if start_date is not None else self.start_date
        eff_end = end_date if end_date is not None else self.end_date

        frame = self._bounded_end_df(eff_end)
        if self.start_date is None and self.warmup_bars_count > 0:
            frame = frame.iloc[self.warmup_bars_count :]
        if eff_start is not None and not frame.empty:
            frame = frame[frame.index.date >= eff_start]

        bars = self._rows_to_bars(frame)
        for i, bar in enumerate(bars):
            if self._stop_requested:
                break
            yield BarCloseEvent(symbol=bar.symbol, dt=bar.dt, bar=bar)
            if i % 500 == 499:
                await asyncio.sleep(0)
