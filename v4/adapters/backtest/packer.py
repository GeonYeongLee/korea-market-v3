"""
Daily Single-File Parquet Packer for Korea Market v4 Backtesting.
Consolidates thousands of per-symbol `.parquet` files into one presorted
`daily_packed/YYYYMMDD.parquet` per trading day without touching raw `daily/`.
"""

from __future__ import annotations

import logging
from datetime import date
from pathlib import Path

import pyarrow.parquet as pq

from v4.adapters.backtest._dates import list_trading_dates, resolve_data_dir
from v4.adapters.backtest.parquet_loader import _read_day_table, _sort_day_table, packed_day_path

logger = logging.getLogger("korea_market.v4.adapters.backtest.packer")

PACK_COLS = [
    "symbol",
    "timestamp",
    "open",
    "high",
    "low",
    "close",
    "volume",
    "turnover",
    "vwap",
    "is_premarket",
]


def pack_trading_days(
    data_dir: str | None = None,
    start_date: date | str | None = None,
    end_date: date | str | None = None,
    overwrite: bool = False,
) -> tuple[int, int]:
    """Packs per-symbol daily parquet files into presorted single-file caches. Returns `(packed, skipped)`."""
    base_dir = resolve_data_dir(data_dir)
    dates = list_trading_dates(base_dir, start_date, end_date)
    packed = 0
    skipped = 0

    for d in dates:
        out_path = packed_day_path(base_dir, d)
        if not overwrite and Path(out_path).is_file():
            skipped += 1
            continue
        day_dir = str(Path(base_dir) / d.strftime("%Y%m%d"))
        table = _read_day_table(day_dir, d, PACK_COLS, use_packed=False)
        if table is None or table.num_rows == 0:
            skipped += 1
            continue

        table = _sort_day_table(table)

        meta = dict(table.schema.metadata or {})
        meta[b"v4_sorted"] = b"1"
        table = table.replace_schema_metadata(meta)

        Path(out_path).parent.mkdir(parents=True, exist_ok=True)
        tmp_path = f"{out_path}.tmp"
        pq.write_table(table, tmp_path, compression="zstd")
        Path(tmp_path).replace(out_path)
        packed += 1

    return packed, skipped
