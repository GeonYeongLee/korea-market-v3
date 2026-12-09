"""
Exact KRX Regular-Session (09:00~15:30) Daily Close & OHLC Extractor.
Reads `daily_packed/YYYYMMDD.parquet` via PyArrow column projection without
modifying `data/dataset_2y/daily_bars_2y.parquet`. Handles optional `is_premarket`
and duplicate `15:30:00` bars (selecting highest turnover = KRX closing auction).
"""

from __future__ import annotations

import logging
import math
import os
from bisect import bisect_left
from collections.abc import Iterable
from concurrent.futures import ThreadPoolExecutor
from datetime import date, datetime
from pathlib import Path

import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

from v4.adapters.backtest._dates import list_trading_dates
from v4.adapters.backtest.parquet_loader import packed_day_path

logger = logging.getLogger("korea_market.v4.adapters.backtest._krx_daily")
_MAX_PREV_DAY_GAP = 14


def _read_regular_table(
    packed_path: str, trade_date: date, req_cols: list[str]
) -> tuple[pa.Table | None, bool]:
    """Reads `packed_path` projected to `req_cols` (+ optional turnover/is_premarket) clamped to `[09:00, 15:30]`."""
    if not Path(packed_path).is_file():
        return None, False
    try:
        pf = pq.ParquetFile(packed_path)
        names = set(pf.schema_arrow.names)
        if not set(req_cols).issubset(names):
            return None, False
        has_pm, has_to = "is_premarket" in names, "turnover" in names
        cols = (
            list(req_cols) + (["turnover"] if has_to else []) + (["is_premarket"] if has_pm else [])
        )
        tbl = pf.read(columns=cols)
    except (pa.ArrowInvalid, OSError) as exc:
        logger.warning("Failed reading packed KRX file (%s): %s", packed_path, exc)
        return None, False
    if tbl.num_rows == 0:
        return None, has_to
    ts_type = tbl.schema.field("timestamp").type
    t0 = pa.scalar(
        datetime(trade_date.year, trade_date.month, trade_date.day, 9, 0, 0), type=ts_type
    )
    t1 = pa.scalar(
        datetime(trade_date.year, trade_date.month, trade_date.day, 15, 30, 0), type=ts_type
    )
    mask = pc.and_(pc.greater_equal(tbl["timestamp"], t0), pc.less_equal(tbl["timestamp"], t1))
    if has_pm:
        mask = pc.and_(mask, pc.invert(pc.fill_null(tbl["is_premarket"], False)))
    tbl = tbl.filter(mask)
    return (tbl if tbl.num_rows > 0 else None), has_to


def extract_krx_regular_day_closes(packed_path: str, trade_date: date) -> dict[str, float]:
    """Extracts `{symbol: krx_regular_close}` at each symbol's final `<= 15:30` bar."""
    tbl, has_to = _read_regular_table(packed_path, trade_date, ["symbol", "timestamp", "close"])
    if tbl is None:
        return {}
    enc = pc.dictionary_encode(tbl["symbol"].combine_chunks())
    codes = enc.indices.to_numpy(zero_copy_only=False)
    syms = [str(s) for s in enc.dictionary.to_pylist()]
    ts = tbl["timestamp"].combine_chunks().cast(pa.int64()).to_numpy(zero_copy_only=False)
    closes = (
        tbl["close"].combine_chunks().to_numpy(zero_copy_only=False).astype(np.float64, copy=False)
    )

    n_syms = len(syms)
    max_ts = np.full(n_syms, np.iinfo(np.int64).min, dtype=np.int64)
    np.maximum.at(max_ts, codes, ts)
    at_max = ts == max_ts[codes]
    c_codes, c_closes = codes[at_max], closes[at_max]
    if has_to and len(c_codes) > n_syms:
        c_to = tbl["turnover"].combine_chunks().to_numpy(zero_copy_only=False)[at_max]
        best_to, best_close = (
            np.full(n_syms, -np.inf, dtype=np.float64),
            np.zeros(n_syms, dtype=np.float64),
        )
        for code, cl, to in zip(c_codes.tolist(), c_closes.tolist(), c_to.tolist(), strict=True):
            if math.isfinite(cl) and cl > 0.0:
                to_val = float(to) if math.isfinite(to) else -1.0
                if to_val > best_to[code]:
                    best_to[code], best_close[code] = to_val, cl
        return {s: float(cl) for s, cl in zip(syms, best_close.tolist(), strict=True) if cl > 0.0}
    return {
        syms[c]: float(cl)
        for c, cl in zip(c_codes.tolist(), c_closes.tolist(), strict=True)
        if math.isfinite(cl) and cl > 0.0
    }


def extract_krx_regular_day_ohlc(packed_path: str, trade_date: date) -> pd.DataFrame:
    """Extracts KRX regular-session (`09:00~15:30`) daily OHLC and turnover per symbol."""
    empty_cols = ["date", "symbol", "open", "high", "low", "close", "turnover"]
    tbl, has_to = _read_regular_table(
        packed_path, trade_date, ["symbol", "timestamp", "open", "high", "low", "close"]
    )
    if tbl is None:
        return pd.DataFrame(columns=empty_cols)
    df = tbl.to_pandas()
    if has_to:
        df = df.sort_values(["timestamp", "turnover"], ascending=[True, False], kind="mergesort")
        df = df.drop_duplicates(subset=["symbol", "timestamp"], keep="first")
    else:
        df = df.sort_values("timestamp", ascending=True, kind="mergesort")
        df["turnover"] = 0.0
    agg = df.groupby("symbol", sort=False, as_index=False).agg(
        open=("open", "first"),
        high=("high", "max"),
        low=("low", "min"),
        close=("close", "last"),
        turnover=("turnover", "sum"),
    )
    agg.insert(0, "date", trade_date)
    return agg


def load_krx_regular_prev_closes(
    data_dir: str,
    target_dates: Iterable[date],
    all_trading_dates: list[date] | None = None,
    max_workers: int = 8,
) -> dict[str, dict[str, float]]:
    """Maps each `d` in `target_dates` to `{symbol: prior_day_krx_1530_close}` (strictly causal)."""
    all_dates = all_trading_dates if all_trading_dates is not None else list_trading_dates(data_dir)
    if not all_dates:
        return {}
    day_pairs: list[tuple[date, date]] = []
    unique_prevs: dict[date, str] = {}
    for d in sorted(set(target_dates)):
        idx = bisect_left(all_dates, d)
        if idx <= 0:
            continue
        d_prev = all_dates[idx - 1]
        if (d - d_prev).days > _MAX_PREV_DAY_GAP:
            continue
        p_path = packed_day_path(data_dir, d_prev)
        if Path(p_path).is_file():
            day_pairs.append((d, d_prev))
            unique_prevs[d_prev] = p_path
    if not unique_prevs:
        return {}

    prev_items = sorted(unique_prevs.items())
    if len(prev_items) <= 2 or max_workers <= 1:
        closes_by_prev = {dp: extract_krx_regular_day_closes(p, dp) for dp, p in prev_items}
    else:
        workers = min(max_workers, len(prev_items), os.cpu_count() or 4)
        with ThreadPoolExecutor(max_workers=workers) as ex:
            results = list(
                ex.map(lambda item: extract_krx_regular_day_closes(item[1], item[0]), prev_items)
            )
        closes_by_prev = {dp: res for (dp, _), res in zip(prev_items, results, strict=True)}

    return {
        d.strftime("%Y-%m-%d"): closes_by_prev[dp] for d, dp in day_pairs if closes_by_prev.get(dp)
    }


def dedup_sorted_day_table(
    table: pa.Table, dts: list[datetime], syms: list[str]
) -> tuple[pa.Table, bool]:
    """Drops duplicate `(minute, symbol)` rows keeping first (highest turnover KRX 15:30 auction)."""
    seen: set[str] = set()
    cur_m: datetime | None = None
    keep_mask: list[bool] | None = None
    n = len(dts)
    for i in range(n):
        dt_r = dts[i]
        sym_r = syms[i]
        if dt_r != cur_m:
            seen.clear()
            cur_m = dt_r
        if sym_r in seen:
            if keep_mask is None:
                keep_mask = [True] * n
            keep_mask[i] = False
        else:
            seen.add(sym_r)
    if keep_mask is None:
        return table, False
    return table.filter(pa.array(keep_mask)), True
