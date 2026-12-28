"""Date and data-directory resolution helpers for Korea Market v4 Backtesting."""

from __future__ import annotations

from datetime import date
from pathlib import Path

from core.utils import parse_date_opt


def resolve_data_dir(custom_path: str | None = None) -> str:
    """Resolves the available 1-minute partitioned dataset directory."""
    candidates = [custom_path, "data/dataset_2y/daily"]
    for path in candidates:
        if path and Path(path).is_dir():
            return path
    return custom_path or "data/dataset_2y/daily"


def parse_date_arg(val: date | str | None) -> date | None:
    """Parses `date`, `YYYY-MM-DD`, or `YYYYMMDD` into `datetime.date`."""
    if val is None:
        return None
    parsed = parse_date_opt(val)
    if parsed is None:
        raise ValueError(f"Unsupported date format: {val!r}")
    return parsed


def list_trading_dates(
    data_dir: str, start_date: date | str | None = None, end_date: date | str | None = None
) -> list[date]:
    """Returns sorted trading dates available in `data_dir` within `[start_date, end_date]`."""
    if not Path(data_dir).is_dir():
        return []
    s_dt, e_dt = parse_date_arg(start_date), parse_date_arg(end_date)
    dates: list[date] = []
    for entry in sorted(p.name for p in Path(data_dir).iterdir()):
        if len(entry) != 8 or not entry.isdigit() or not (Path(data_dir) / entry).is_dir():
            continue
        d_val = date(int(entry[:4]), int(entry[4:6]), int(entry[6:8]))
        if (s_dt is not None and d_val < s_dt) or (e_dt is not None and d_val > e_dt):
            continue
        dates.append(d_val)
    return dates
