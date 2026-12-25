"""
Parquet Daily Feature, ATR20 & Prev-Close Loader for Korea Market v4.
Provides causal t-1 feature computation and predicate-pushdown parquet reading.
"""

from __future__ import annotations

import logging
from collections.abc import Iterable
from datetime import date, timedelta
from pathlib import Path

import numpy as np
import pandas as pd
import pyarrow
import pyarrow.dataset as ds
import pyarrow.types as patypes

from core.dynamic_features import DynamicFeatureProvider, SymbolDynamicFeatures
from v4.adapters.backtest._dates import list_trading_dates
from v4.adapters.backtest._krx_daily import load_krx_regular_prev_closes

logger = logging.getLogger("korea_market.v4.adapters.backtest.feature_loader")


def choose_cutoff(
    daily_file: str, start_date: date | None, target_date: date | None
) -> date | None:
    """Selects causal lookback cutoff date for daily parquet predicate pushdown."""
    if start_date is not None:
        ref = min(start_date, target_date) if target_date else start_date
        return ref - timedelta(days=120)
    if Path(daily_file).exists() and Path(daily_file).stat().st_size <= 20_000_000:
        return None
    base = target_date if target_date is not None else date(2024, 10, 1)
    return min(base, date(2024, 10, 1)) - timedelta(days=120)


def read_filtered_daily(
    daily_file: str, cols: list[str], cutoff: date | None, end_date: date | None
) -> pd.DataFrame:
    """Reads daily_bars parquet with optional `[cutoff, end_date]` pyarrow predicate pushdown."""
    if not Path(daily_file).exists():
        return pd.DataFrame()
    if cutoff is None and end_date is None:
        return pd.read_parquet(daily_file, columns=cols)
    try:
        dataset = ds.dataset(daily_file, format="parquet")
        avail = [c for c in cols if c in dataset.schema.names]
        date_type = dataset.schema.field("date").type
        filt = None
        for bound, op in ((cutoff, ">="), (end_date, "<=")):
            if bound is None:
                continue
            if patypes.is_date(date_type):
                val = bound
            elif patypes.is_timestamp(date_type):
                val = pd.Timestamp(bound)
            else:
                val = bound.isoformat()
            expr = (ds.field("date") >= val) if op == ">=" else (ds.field("date") <= val)
            filt = expr if filt is None else (filt & expr)
        return dataset.to_table(columns=avail, filter=filt).to_pandas()
    # pyarrow is imported at module level here, so `pyarrow.lib.ArrowException`
    # (base of ArrowInvalid/ArrowNotImplementedError/ArrowIndexError/...) is safe
    # to reference statically; RuntimeError/NotImplementedError cover
    # ArrowNotImplementedError even if the lib symbol moves.
    except (
        ImportError,
        OSError,
        ValueError,
        KeyError,
        AttributeError,
        TypeError,
        RuntimeError,
        NotImplementedError,
        pyarrow.lib.ArrowException,
    ) as exc:
        logger.debug(f"Predicate pushdown fallback for {daily_file}: {exc}", exc_info=True)
        return pd.read_parquet(daily_file, columns=cols)


def populate_prev_closes(
    df: pd.DataFrame, prev_closes_by_date: dict[str, dict[str, float]]
) -> None:
    """Populates `prev_closes_by_date[YYYY-MM-DD][symbol]` from a daily DataFrame."""
    prev_closes_by_date.clear()
    if df.empty or "prev_close" not in df.columns:
        return
    df = df.dropna(subset=["prev_close"])
    df = df[df["prev_close"] > 0.0]
    if df.empty:
        return
    date_strs = pd.to_datetime(df["date"]).dt.strftime("%Y-%m-%d").tolist()
    syms = df["symbol"].astype(str).tolist()
    pcs = df["prev_close"].astype(float).tolist()
    for d_str, sym, pc in zip(date_strs, syms, pcs, strict=True):
        prev_closes_by_date.setdefault(d_str, {})[sym] = pc


def _populate_rolling_high_map(
    df: pd.DataFrame,
    grp: pd.core.groupby.generic.DataFrameGroupBy,
    window: int,
    min_periods: int,
    out_map: dict[str, dict[str, float]] | None,
) -> None:
    """Computes strictly causal `.shift(1)` rolling high into `out_map[date_str][symbol]`."""
    if out_map is None:
        return
    out_map.clear()
    col = f"_prev_{window}d_high"
    roll = (
        grp["high"].rolling(window, min_periods=min_periods).max().reset_index(level=0, drop=True)
    )
    shifted = roll.groupby(df["symbol"], sort=False).shift(1)
    tmp = df[["date_str", "symbol"]].assign(**{col: shifted}).dropna(subset=[col])
    for d_str, sym, val in zip(
        tmp["date_str"].tolist(),
        tmp["symbol"].astype(str).tolist(),
        tmp[col].tolist(),
        strict=True,
    ):
        if np.isfinite(val) and val > 0.0:
            out_map.setdefault(d_str, {})[sym] = float(val)


def _populate_extra_lookback_maps(
    df: pd.DataFrame,
    grp: pd.core.groupby.generic.DataFrameGroupBy,
    prev_4d_ret_by_date: dict[str, dict[str, float]] | None,
    prev_5d_ret_by_date: dict[str, dict[str, float]] | None,
    prev_nxt_active_by_date: dict[str, dict[str, bool]] | None,
) -> None:
    if "close" in df.columns:
        for shift_n, target in ((5, prev_4d_ret_by_date), (6, prev_5d_ret_by_date)):
            if target is None:
                continue
            ret_s = ((grp["close"].shift(1) / grp["close"].shift(shift_n)) - 1.0) * 100.0
            r_df = df[["date_str", "symbol"]].assign(_r=ret_s).dropna(subset=["_r"])
            for d_str, sym, val in zip(
                r_df["date_str"].tolist(),
                r_df["symbol"].astype(str).tolist(),
                r_df["_r"].tolist(),
                strict=True,
            ):
                if np.isfinite(val):
                    target.setdefault(d_str, {})[sym] = float(val)
    if prev_nxt_active_by_date is not None and "is_nxt_active" in df.columns:
        pnxt = grp["is_nxt_active"].shift(1).eq(True)
        pn_df = df[["date_str", "symbol"]].assign(_pnxt=pnxt)
        for d_str, sym, flag in zip(
            pn_df["date_str"].tolist(),
            pn_df["symbol"].astype(str).tolist(),
            pn_df["_pnxt"].tolist(),
            strict=True,
        ):
            if flag:
                prev_nxt_active_by_date.setdefault(d_str, {})[sym] = True


def populate_features_and_prev_closes(
    df: pd.DataFrame,
    feature_provider: DynamicFeatureProvider,
    prev_closes_by_date: dict[str, dict[str, float]],
    prev_60d_high_by_date: dict[str, dict[str, float]] | None = None,
    prev_20d_high_by_date: dict[str, dict[str, float]] | None = None,
    prev_day_stats_by_date: dict[str, dict[str, tuple[float, float]]] | None = None,
    prev_4d_ret_by_date: dict[str, dict[str, float]] | None = None,
    prev_5d_ret_by_date: dict[str, dict[str, float]] | None = None,
    prev_nxt_active_by_date: dict[str, dict[str, bool]] | None = None,
) -> None:
    """Computes strictly causal t-1 ATR20% / ADTO20 / 20d&60d-high / Day-1 / 4d&5d-ret / NXT features."""
    prev_closes_by_date.clear()
    for m in (
        prev_60d_high_by_date,
        prev_20d_high_by_date,
        prev_day_stats_by_date,
        prev_4d_ret_by_date,
        prev_5d_ret_by_date,
        prev_nxt_active_by_date,
    ):
        if m is not None:
            m.clear()
    feature_provider._stock_features_by_date.clear()
    if df.empty:
        feature_provider._sorted_stock_dates = []
        feature_provider._is_loaded = True
        if hasattr(feature_provider, "_latest_settled_stock_date"):
            feature_provider._latest_settled_stock_date = None
        if hasattr(feature_provider, "_latest_settled_features"):
            feature_provider._latest_settled_features = {}
        return

    df["date_str"] = pd.to_datetime(df["date"]).dt.strftime("%Y-%m-%d")
    populate_prev_closes(
        df[["date_str", "symbol", "prev_close"]].rename(columns={"date_str": "date"}),
        prev_closes_by_date,
    )

    df = df.sort_values(["symbol", "date_str"]).reset_index(drop=True)
    pc = df["prev_close"].fillna(df["close"])
    df["tr"] = np.maximum(
        df["high"] - df["low"],
        np.maximum(np.abs(df["high"] - pc), np.abs(df["low"] - pc)),
    )
    grp = df.groupby("symbol", sort=False)
    df["atr20"] = grp["tr"].rolling(20, min_periods=5).mean().reset_index(level=0, drop=True)
    df["prior_atr20_pct"] = (grp["atr20"].shift(1) / grp["close"].shift(1)).replace(
        [np.inf, -np.inf], np.nan
    )
    df["prior_adto20"] = grp["adto20"].shift(1)
    _populate_rolling_high_map(df, grp, 60, 1, prev_60d_high_by_date)
    _populate_rolling_high_map(df, grp, 20, 5, prev_20d_high_by_date)
    if prev_day_stats_by_date is not None and "turnover" in df.columns:
        if "change_pct" in df.columns:
            p_chg = grp["change_pct"].shift(1)
        else:
            p_chg = ((grp["close"].shift(1) / grp["close"].shift(2)) - 1.0) * 100.0
        p_to = grp["turnover"].shift(1)
        p_df = df[["date_str", "symbol"]].assign(_p_chg=p_chg, _p_to=p_to).dropna(subset=["_p_chg", "_p_to"])
        for d_str, sym, chg_v, to_v in zip(
            p_df["date_str"].tolist(),
            p_df["symbol"].astype(str).tolist(),
            p_df["_p_chg"].tolist(),
            p_df["_p_to"].tolist(),
            strict=True,
        ):
            if np.isfinite(chg_v) and np.isfinite(to_v) and to_v > 0.0:
                prev_day_stats_by_date.setdefault(d_str, {})[sym] = (float(chg_v), float(to_v))
    _populate_extra_lookback_maps(
        df, grp, prev_4d_ret_by_date, prev_5d_ret_by_date, prev_nxt_active_by_date
    )
    clean = df.dropna(subset=["prior_atr20_pct", "prior_adto20"])

    by_date = feature_provider._stock_features_by_date
    for d_str, sym, a, ad in zip(
        clean["date_str"].tolist(),
        clean["symbol"].astype(str).tolist(),
        clean["prior_atr20_pct"].tolist(),
        clean["prior_adto20"].tolist(),
        strict=True,
    ):
        if np.isfinite(a) and a > 0.0 and np.isfinite(ad) and ad > 0.0:
            by_date.setdefault(d_str, {})[sym] = SymbolDynamicFeatures(
                prior_atr20_pct=float(a), prior_adto20=float(ad)
            )

    feature_provider._sorted_stock_dates = sorted(by_date.keys())
    feature_provider._is_loaded = True
    if hasattr(feature_provider, "_latest_settled_features") and hasattr(
        feature_provider, "_latest_settled_stock_date"
    ):
        eod = df.assign(
            eod_atr=(df["atr20"] / df["close"]).replace([np.inf, -np.inf], np.nan)
        ).dropna(subset=["eod_atr", "adto20", "close"])
        settled: dict[str, SymbolDynamicFeatures] = {}
        if not eod.empty:
            last_sym = eod.groupby("symbol", sort=False).last()
            for s, row in last_sym.iterrows():
                if (
                    np.isfinite(row["eod_atr"])
                    and row["eod_atr"] > 0.0
                    and np.isfinite(row["adto20"])
                    and row["adto20"] > 0.0
                ):
                    settled[str(s)] = SymbolDynamicFeatures(
                        prior_atr20_pct=float(row["eod_atr"]), prior_adto20=float(row["adto20"])
                    )
            feature_provider._latest_settled_stock_date = str(last_sym["date_str"].max())
        else:
            feature_provider._latest_settled_stock_date = None
        feature_provider._latest_settled_features = settled


def overlay_krx_regular_prev_closes(
    data_dir: str,
    prev_closes_by_date: dict[str, dict[str, float]],
    start_date: date | None = None,
    end_date: date | None = None,
    target_dates: Iterable[date] | None = None,
    all_trading_dates: list[date] | None = None,
) -> list[date]:
    """
    Overlays exact KRX regular-session (`09:00~15:30`) prior-day closes from
    `daily_packed/*.parquet` onto `prev_closes_by_date[YYYY-MM-DD][symbol]`.
    Falls back to existing `daily_bars_2y.parquet` entries for missing days/symbols.
    Returns the list of target dates processed.
    """
    all_dates = all_trading_dates if all_trading_dates is not None else list_trading_dates(data_dir)
    if target_dates is not None:
        dates = sorted(set(target_dates))
    else:
        dates = [
            d
            for d in all_dates
            if (start_date is None or d >= start_date) and (end_date is None or d <= end_date)
        ]
    if not dates:
        return []
    krx_prevs = load_krx_regular_prev_closes(data_dir, dates, all_trading_dates=all_dates)
    for d_str, sym_closes in krx_prevs.items():
        prev_closes_by_date.setdefault(d_str, {}).update(sym_closes)
    return dates
