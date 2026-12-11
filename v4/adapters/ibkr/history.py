"""IBKR historical bar fetching helpers."""
from __future__ import annotations

import asyncio
from datetime import UTC, date, datetime, time, timedelta
from typing import Any

import pandas as pd

from v4.adapters.ibkr.feed import _bar_to_minute_bar
from v4.core.models import MinuteBar


async def fetch_history_for_feed(
    feed: Any,
    symbol: str,
    lookback_bars: int,
    as_of: date | None = None,
) -> list[MinuteBar]:
    root = symbol if symbol in feed._contracts else feed.symbol_root
    contract = feed._contracts.get(root) or feed._contract
    if feed._ib is None or contract is None:
        raise RuntimeError("IbkrFuturesFeed must be started before fetch_history()")
    bars_per_day = 1400
    days = max(1, (int(lookback_bars) + bars_per_day - 1) // bars_per_day + 2)
    end_str = ""
    if as_of is not None:
        end_str = datetime.combine(as_of, time(23, 59), tzinfo=UTC).strftime("%Y%m%d-%H:%M:%S UTC")
    collected: dict[pd.Timestamp, MinuteBar] = {}
    remaining = days
    cur_end = end_str
    while remaining > 0:
        chunk_d = min(2, remaining)
        raw_chunk = await feed._ib.reqHistoricalDataAsync(
            contract, endDateTime=cur_end, durationStr=f"{chunk_d} D",
            barSizeSetting="1 min", whatToShow="TRADES", useRTH=False, formatDate=2, keepUpToDate=False,
        )
        chunk_bars = [_bar_to_minute_bar(root, b) for b in (raw_chunk or [])]
        if not chunk_bars:
            break
        for mb in chunk_bars:
            collected[pd.Timestamp(mb.dt)] = mb
        oldest_utc = min(pd.Timestamp(mb.dt).tz_convert("UTC") for mb in chunk_bars).to_pydatetime()
        new_end_str = (oldest_utc - timedelta(seconds=1)).strftime("%Y%m%d-%H:%M:%S")
        if new_end_str == cur_end:
            break
        cur_end = new_end_str
        remaining -= chunk_d
        if remaining > 0:
            await asyncio.sleep(0.2)
    bars = [collected[k] for k in sorted(collected.keys())]
    if bars and as_of is not None:
        cutoff = datetime.combine(as_of, time(23, 59, 59), tzinfo=UTC)
        bars = [b for b in bars if pd.Timestamp(b.dt).tz_convert("UTC").to_pydatetime() <= cutoff]
    return bars[-int(lookback_bars):] if int(lookback_bars) > 0 else []
