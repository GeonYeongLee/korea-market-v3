"""
Fast Parquet Day Loader & Pre-Indexer for Korea Market v4 Backtesting.
Reads `YYYYMMDD/*.parquet`, accumulates canonical integrated `cum_turnover`
starting from 08:00:00, separates regular-session bars (>= market_open_time),
and sorts per minute by `(dt ASC, turnover DESC, symbol ASC)`.
"""

from __future__ import annotations

import logging
import os
from dataclasses import dataclass, field
from datetime import date, datetime, time
from pathlib import Path

import numpy as np
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.dataset as ds

from adapters.backtest._dates import list_trading_dates, parse_date_arg, resolve_data_dir  # noqa: F401
from engine.models import MinuteBar

logger = logging.getLogger("korea_market.adapters.backtest.parquet_loader")


def _resolve_session_bounds(
    times: list[time], raw_pms: list[bool | None] | None
) -> tuple[time, time]:
    """Determines `(market_open_time, market_close_time)` from regular-session timestamps."""
    min_reg: time | None = None
    max_1530: time | None = None
    max_1630: time | None = None
    t_0900, t_1400, t_1530, t_1630 = time(9, 0), time(14, 0), time(15, 30), time(16, 30)
    n = len(times)
    for i in range(n):
        t = times[i]
        pm = raw_pms[i] if raw_pms is not None else None
        is_pm = bool(pm) if pm is not None else (t < t_0900)
        if is_pm:
            continue
        if min_reg is None or t < min_reg:
            min_reg = t
        if t <= t_1530 and (max_1530 is None or t > max_1530):
            max_1530 = t
        if t <= t_1630 and (max_1630 is None or t > max_1630):
            max_1630 = t

    if min_reg is None:
        return t_0900, t_1530
    is_late_open = min_reg.hour >= 10
    m_open = time(10, 0) if is_late_open else t_0900
    max_reg = (
        max_1630 if (is_late_open and max_1630 is not None and max_1630 > t_1530) else max_1530
    )
    m_close = max_reg if (max_reg is not None and t_1400 <= max_reg <= t_1630) else t_1530
    return m_open, m_close


@dataclass(slots=True)
class DayBarIndex:
    """Pre-sorted, pre-indexed intraday bar store for a single trading date."""

    trade_date: date
    market_open_time: time = time(9, 0)
    market_close_time: time = time(15, 30)
    sorted_minutes: list[datetime] = field(default_factory=list)
    minute_slices: dict[datetime, tuple[int, int]] = field(default_factory=dict)
    syms: list[str] = field(default_factory=list)
    dts: list[datetime] = field(default_factory=list)
    opens: list[float] = field(default_factory=list)
    highs: list[float] = field(default_factory=list)
    lows: list[float] = field(default_factory=list)
    closes: list[float] = field(default_factory=list)
    vols: list[int] = field(default_factory=list)
    tos: list[float] = field(default_factory=list)
    vwaps: list[float] = field(default_factory=list)
    cum_tos: list[float] = field(default_factory=list)
    is_pms: list[bool] = field(default_factory=list)
    _bar_cache: dict[int, MinuteBar] = field(default_factory=dict, repr=False)

    def bar(self, idx: int) -> MinuteBar:
        """Lazily builds and caches a `MinuteBar` for sorted row index `idx`."""
        b = self._bar_cache.get(idx)
        if b is None:
            b = MinuteBar(
                symbol=self.syms[idx],
                dt=self.dts[idx],
                open=self.opens[idx],
                high=self.highs[idx],
                low=self.lows[idx],
                close=self.closes[idx],
                volume=self.vols[idx],
                turnover=self.tos[idx],
                vwap=self.vwaps[idx],
                cum_turnover=self.cum_tos[idx],
                is_premarket=self.is_pms[idx],
                source="parquet",
            )
            self._bar_cache[idx] = b
        return b

    def get_minute_range(self, m_dt: datetime) -> tuple[int, int]:
        """O(1) slice range `(start, end)` in sorted column arrays for minute `m_dt`."""
        return self.minute_slices.get(m_dt, (0, 0))


def _col_floats(table: pa.Table, col: str, avail: set[str], n: int) -> list[float]:
    if col not in avail:
        return [0.0] * n
    arr = table[col].combine_chunks().to_numpy(zero_copy_only=False).astype(np.float64, copy=False)
    return np.nan_to_num(arr, nan=0.0, posinf=0.0, neginf=0.0).tolist()


def _extract_minute_dts(ts_col: pa.ChunkedArray) -> tuple[list[datetime], list[time]]:
    """Extracts interned minute-floored `datetime` and `time` lists via PyArrow."""
    floored = pc.floor_temporal(ts_col, unit="minute").combine_chunks()
    uniq_pa = pc.unique(floored)
    uniq_dts = [
        (v.to_pydatetime() if hasattr(v, "to_pydatetime") else v).replace(second=0, microsecond=0)
        for v in uniq_pa.to_pylist()
    ]
    uniq_times = [dt.time() for dt in uniq_dts]
    idx_arr = pc.index_in(floored, value_set=uniq_pa).to_numpy(zero_copy_only=False)
    return [uniq_dts[i] for i in idx_arr], [uniq_times[i] for i in idx_arr]


def _has_parquet_magic(path: str) -> bool:
    try:
        if Path(path).stat().st_size < 12:
            return False
        with Path(path).open("rb") as f:
            data = f.read(4)
            f.seek(-4, os.SEEK_END)
            return data == b"PAR1" and f.read(4) == b"PAR1"
    except OSError:
        return False


def _query_dataset(
    files: list[str],
    trade_date: date,
    columns: list[str],
    symbols: set[str] | None,
    *,
    before_time: time | None = None,
) -> pa.Table | None:
    ds_obj = ds.dataset(files, format="parquet")
    avail = [c for c in columns if c in ds_obj.schema.names]
    if "timestamp" not in avail or "symbol" not in avail:
        return None
    from engine.market_models import LATE_OPEN_CALENDAR

    session_close = LATE_OPEN_CALENDAR.get(trade_date, (time(9, 0), time(15, 30)))[1]
    ts_type = ds_obj.schema.field("timestamp").type
    cutoff_t = before_time if before_time is not None else session_close
    max_dt = datetime(
        trade_date.year,
        trade_date.month,
        trade_date.day,
        cutoff_t.hour,
        cutoff_t.minute,
        0,
    )
    filt = (
        ds.field("timestamp") < pa.scalar(max_dt, type=ts_type)
        if before_time is not None
        else ds.field("timestamp") <= pa.scalar(max_dt, type=ts_type)
    )
    if symbols is not None:
        filt = filt & ds.field("symbol").isin(list(symbols))
    return ds_obj.to_table(columns=avail, filter=filt)


def packed_day_path(data_dir: str, trade_date: date) -> str:
    """Returns `.../daily_packed/YYYYMMDD.parquet` path alongside `data_dir`."""
    norm = Path(data_dir)
    packed_dir = norm.parent / f"{norm.name}_packed"
    return str(packed_dir / f"{trade_date:%Y%m%d}.parquet")


def extended_packed_day_path(data_dir: str, trade_date: date) -> str:
    """Returns `.../daily_packed_extended/YYYYMMDD.parquet` path alongside `data_dir`."""
    norm = Path(data_dir)
    ext_dir = norm.parent / f"{norm.name}_packed_extended"
    return str(ext_dir / f"{trade_date:%Y%m%d}.parquet")


def _sort_day_table(table: pa.Table) -> pa.Table:
    """Sorts a daily bar table canonically by `(timestamp ASC, turnover DESC, symbol ASC)`."""
    avail = set(table.schema.names)
    sort_keys = [("timestamp", "ascending")]
    if "turnover" in avail:
        sort_keys.append(("turnover", "descending"))
    sort_keys.append(("symbol", "ascending"))
    return table.sort_by(sort_keys)


def _read_day_table(
    day_dir: str,
    trade_date: date,
    columns: list[str],
    symbols: set[str] | None = None,
    use_packed: bool = True,
) -> pa.Table | None:
    if use_packed:
        packed_path = packed_day_path(str(Path(day_dir).parent), trade_date)
        if Path(packed_path).is_file():
            try:
                return _query_dataset([packed_path], trade_date, columns, symbols)
            except (pa.ArrowInvalid, OSError) as exc:
                logger.warning(
                    f"Packed parquet read failed ({packed_path}): {exc}; falling back to raw dir."
                )
    if not Path(day_dir).is_dir():
        return None
    files = [str(p) for p in Path(day_dir).iterdir() if p.name.endswith(".parquet")]
    if symbols is not None:
        files = [p for p in files if Path(p).stem in symbols]
    if not files:
        return None
    try:
        return _query_dataset(files, trade_date, columns, symbols)
    except (pa.ArrowInvalid, OSError) as exc:
        logger.warning(
            f"Parquet batch read failed in {day_dir} ({exc}); filtering corrupted files."
        )
        valid = [p for p in files if _has_parquet_magic(p)]
        if not valid:
            return None
        try:
            return _query_dataset(valid, trade_date, columns, symbols)
        except (pa.ArrowInvalid, OSError):
            tables = []
            for p in valid:
                try:
                    tbl = _query_dataset([p], trade_date, columns, symbols)
                    if tbl is not None and tbl.num_rows > 0:
                        tables.append(tbl)
                except (pa.ArrowInvalid, OSError) as sub_exc:
                    logger.warning(f"Skipping corrupted parquet file {p}: {sub_exc}")
            return pa.concat_tables(tables, promote_options="permissive") if tables else None


def detect_session_times(day_dir: str, trade_date: date) -> tuple[time, time]:
    """Detects `(market_open_time, market_close_time)` from day parquet files."""
    table = _read_day_table(day_dir, trade_date, ["symbol", "timestamp", "is_premarket"])
    if table is None or table.num_rows == 0:
        return time(9, 0), time(15, 30)
    _, times = _extract_minute_dts(table["timestamp"])
    raw_pms = table["is_premarket"].to_pylist() if "is_premarket" in table.schema.names else None
    return _resolve_session_bounds(times, raw_pms)


def _merge_extended_premarket(
    reg_table: pa.Table | None,
    day_dir: str,
    trade_date: date,
    columns: list[str],
    symbols: set[str] | None,
) -> pa.Table | None:
    """Merges `< 09:00` premarket bars from `daily_packed_extended/` onto the regular table."""
    from engine.market_models import LATE_OPEN_CALENDAR

    if trade_date in LATE_OPEN_CALENDAR:
        return reg_table
    ext_path = extended_packed_day_path(str(Path(day_dir).parent), trade_date)
    if not Path(ext_path).is_file():
        return reg_table
    try:
        pm_tbl = _query_dataset([ext_path], trade_date, columns, symbols, before_time=time(9, 0))
    except (pa.ArrowInvalid, OSError) as exc:
        logger.warning(f"Extended premarket read failed ({ext_path}): {exc}")
        return reg_table
    if pm_tbl is None or pm_tbl.num_rows == 0:
        return reg_table
    if "is_premarket" in pm_tbl.schema.names:
        idx = pm_tbl.schema.get_field_index("is_premarket")
        pm_tbl = pm_tbl.set_column(idx, "is_premarket", pa.repeat(True, pm_tbl.num_rows))
    if reg_table is None or reg_table.num_rows == 0:
        return pm_tbl
    return pa.concat_tables([pm_tbl, reg_table], promote_options="permissive")


def load_day_bar_index(
    day_dir: str,
    trade_date: date,
    symbols: set[str] | None = None,
    *,
    include_premarket: bool = False,
) -> DayBarIndex:
    """Loads, sorts, accumulates `cum_turnover`, and indexes a single trading day."""
    req_cols = [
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
    table = _read_day_table(day_dir, trade_date, req_cols, symbols=symbols)
    has_ext_pm = False
    if include_premarket:
        merged = _merge_extended_premarket(table, day_dir, trade_date, req_cols, symbols)
        has_ext_pm = merged is not table and merged is not None
        table = merged
    if table is None or table.num_rows == 0:
        return DayBarIndex(trade_date=trade_date)

    avail = set(table.schema.names)
    is_presorted = (
        symbols is None
        and not has_ext_pm
        and (table.schema.metadata or {}).get(b"v4_sorted") == b"1"
    )
    if not is_presorted:
        table = _sort_day_table(table)

    n = table.num_rows
    dts, times = _extract_minute_dts(table["timestamp"])
    syms = [str(s) for s in table["symbol"].to_pylist()]
    from adapters.backtest._krx_daily import dedup_sorted_day_table

    table, deduped = dedup_sorted_day_table(table, dts, syms)
    if deduped:
        n = table.num_rows
        dts, times = _extract_minute_dts(table["timestamp"])
        syms = [str(s) for s in table["symbol"].to_pylist()]
    raw_pms = table["is_premarket"].to_pylist() if "is_premarket" in avail else None
    m_open, m_close = _resolve_session_bounds(times, raw_pms)
    opens, highs, lows, closes, tos, vwaps = (
        _col_floats(table, c, avail, n)
        for c in ("open", "high", "low", "close", "turnover", "vwap")
    )
    vols = (
        np.nan_to_num(table["volume"].combine_chunks().to_numpy(zero_copy_only=False), nan=0.0)
        .astype(np.int64, copy=False)
        .tolist()
        if "volume" in avail
        else [0] * n
    )

    cum_tos, is_pms = [0.0] * n, [False] * n
    cum_tracker: dict[str, float] = {}
    sorted_minutes: list[datetime] = []
    minute_slices: dict[datetime, tuple[int, int]] = {}

    cur_min: datetime | None = None
    cur_start = 0
    for i in range(n):
        dt, sym = dts[i], syms[i]
        pm = raw_pms[i] if raw_pms is not None else None
        is_pm_row = (bool(pm) if pm is not None else False) or (times[i] < m_open)
        is_pms[i] = is_pm_row
        if is_pm_row:
            cum_tos[i] = cum_tracker.get(sym, 0.0)
        else:
            ct = cum_tracker.get(sym, 0.0) + tos[i]
            cum_tracker[sym] = cum_tos[i] = ct
        if dt != cur_min:
            if cur_min is not None:
                minute_slices[cur_min] = (cur_start, i)
            cur_min, cur_start = dt, i
            sorted_minutes.append(dt)
    if cur_min is not None:
        minute_slices[cur_min] = (cur_start, n)

    return DayBarIndex(
        trade_date=trade_date,
        market_open_time=m_open,
        market_close_time=m_close,
        sorted_minutes=sorted_minutes,
        minute_slices=minute_slices,
        syms=syms,
        dts=dts,
        opens=opens,
        highs=highs,
        lows=lows,
        closes=closes,
        vols=vols,
        tos=tos,
        vwaps=vwaps,
        cum_tos=cum_tos,
        is_pms=is_pms,
    )


class CurrentDayStore:
    """Single-slot store holding the active trading date's `DayBarIndex`."""

    def __init__(self) -> None:
        self._date: date | None = None
        self._symbols: frozenset[str] | None = None
        self._include_pm: bool = False
        self._index: DayBarIndex | None = None

    def get(self, d: date) -> DayBarIndex | None:
        if self._date == d and self._symbols is None:
            return self._index
        return None

    def get_or_load(
        self,
        day_dir: str,
        d: date,
        symbols: set[str] | None = None,
        *,
        include_premarket: bool = False,
    ) -> DayBarIndex:
        sym_key = frozenset(symbols) if symbols is not None else None
        if (
            self._date == d
            and self._index is not None
            and self._symbols == sym_key
            and self._include_pm == bool(include_premarket)
        ):
            return self._index
        idx = load_day_bar_index(day_dir, d, symbols=symbols, include_premarket=include_premarket)
        self._date = d
        self._symbols = sym_key
        self._include_pm = bool(include_premarket)
        self._index = idx
        return idx

    def clear(self) -> None:
        self._date = None
        self._symbols = None
        self._index = None
