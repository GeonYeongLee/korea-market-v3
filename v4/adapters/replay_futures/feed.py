"""
Deterministic Parquet/DataFrame Historical Replay Feed (`IFuturesFeedPort`).

Streams local OHLCV 1-minute bars into `NqLiveTradingRunner` using the exact same
`BarCloseEvent` / `MinuteBar` / `fetch_warmup_bars` contract as live IBKR TWS feeds,
enabling zero-divergence event-replay backtesting without touching paid APIs.
"""
from __future__ import annotations

import asyncio
from datetime import date, datetime
from pathlib import Path
from typing import AsyncIterator, List, Optional, Union
from zoneinfo import ZoneInfo

import pandas as pd

from v4.models import BarCloseEvent, MarketEvent, MinuteBar
from v4.nq.ports import IFuturesFeedPort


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


class ParquetReplayFeed(IFuturesFeedPort):
    """Historical local DataFrame/Parquet feed implementing `IFuturesFeedPort`."""

    def __init__(
        self,
        df: Optional[pd.DataFrame] = None,
        *,
        parquet_path: Optional[Union[str, Path]] = None,
        symbol_root: str = "NQ",
        start_date: Optional[date] = None,
        end_date: Optional[date] = None,
        warmup_bars_count: int = 0,
        tz: str = "US/Eastern",
        contract_month: Optional[str] = None,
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

        self._df = _normalize_replay_df(raw_df, self.tz)
        self._subscribed: List[str] = [self.symbol_root]
        self._stop_requested: bool = False

    def set_date_range(
        self,
        start_date: Optional[date] = None,
        end_date: Optional[date] = None,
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

    async def subscribe(self, symbol: str, is_nxt: Optional[bool] = None) -> bool:
        if symbol not in self._subscribed:
            self._subscribed.append(symbol)
        return True

    async def unsubscribe(self, symbol: str) -> None:
        self._subscribed = [s for s in self._subscribed if s != symbol]

    def active_symbols(self) -> List[str]:
        return list(self._subscribed)

    async def refresh_contract_if_rolled(self, as_of: Optional[date] = None) -> bool:
        return False

    def _rows_to_bars(self, frame: pd.DataFrame) -> List[MinuteBar]:
        if frame.empty:
            return []
        opens = frame["open"].astype(float).tolist()
        highs = frame["high"].astype(float).tolist()
        lows = frame["low"].astype(float).tolist()
        closes = frame["close"].astype(float).tolist()
        vols = frame["volume"].fillna(0).astype(float).tolist() if "volume" in frame.columns else [0.0] * len(frame)
        bars: List[MinuteBar] = []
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

    async def fetch_warmup_bars(
        self, duration_str: str = "35 D", max_chunk_days: int = 2
    ) -> List[MinuteBar]:
        if self._df.empty:
            return []
        if self.start_date is not None:
            local_dates = self._df.index.date
            warm_df = self._df[local_dates < self.start_date]
            if self.warmup_bars_count > 0:
                warm_df = warm_df.tail(self.warmup_bars_count)
            return self._rows_to_bars(warm_df)
        if self.warmup_bars_count > 0:
            return self._rows_to_bars(self._df.iloc[: self.warmup_bars_count])
        return []

    async def stream_events(
        self, start_date: Optional[date] = None, end_date: Optional[date] = None
    ) -> AsyncIterator[MarketEvent]:
        if self._df.empty:
            return
        eff_start = start_date if start_date is not None else self.start_date
        eff_end = end_date if end_date is not None else self.end_date

        frame = self._df
        if eff_start is not None or eff_end is not None:
            local_dates = frame.index.date
            mask = pd.Series(True, index=frame.index)
            if eff_start is not None:
                mask &= local_dates >= eff_start
            if eff_end is not None:
                mask &= local_dates <= eff_end
            frame = frame[mask.values]
        elif self.warmup_bars_count > 0:
            frame = frame.iloc[self.warmup_bars_count :]

        bars = self._rows_to_bars(frame)
        for i, bar in enumerate(bars):
            if self._stop_requested:
                break
            yield BarCloseEvent(symbol=bar.symbol, dt=bar.dt, bar=bar)
            if i % 500 == 499:
                await asyncio.sleep(0)
