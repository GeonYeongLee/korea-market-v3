"""Parquet I/O for futures replay (feature computation lives in strategies)."""
from __future__ import annotations

import os
from pathlib import Path

import pandas as pd

DEFAULT_NQ_DATA_DIR = Path(os.getenv("NQ_DATA_DIR", r"d:\repo\nq-trade\data\processed"))


def resolve_nq_data_dir(data_dir: str | Path | None = None) -> Path:
    path = Path(data_dir) if data_dir is not None else DEFAULT_NQ_DATA_DIR
    if not path.exists():
        raise FileNotFoundError(f"NQ processed parquet directory not found: {path}")
    return path


def load_nq_parquet_bars(
    start_year: int | None = None,
    end_year: int | None = None,
    data_dir: str | Path | None = None,
) -> pd.DataFrame:
    """Loads local processed NQ 1-minute parquet files without touching any paid API."""
    root = resolve_nq_data_dir(data_dir)
    files = sorted(root.glob("NQ_c_0_1m_processed_20*.parquet"))
    files = [f for f in files if "latest" not in f.name]
    selected = []
    for f in files:
        try:
            yr = int(f.stem.split("_")[-1])
        except ValueError:
            continue
        if start_year is not None and yr < start_year:
            continue
        if end_year is not None and yr > end_year:
            continue
        selected.append(f)
    if not selected:
        raise ValueError(f"No NQ parquet files in {root} for years {start_year}..{end_year}")

    df = pd.concat([pd.read_parquet(f) for f in selected])
    df = df[~df.index.duplicated(keep="first")].sort_index()
    if "time_et" not in df.columns:
        idx = df.index if df.index.tz is not None else df.index.tz_localize("UTC")
        df["time_et"] = idx.tz_convert("US/Eastern")
    if "date_et" not in df.columns:
        df["date_et"] = df["time_et"].dt.strftime("%Y-%m-%d")
    return df
