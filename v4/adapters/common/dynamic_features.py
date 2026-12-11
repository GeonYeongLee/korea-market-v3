"""
Dynamic Feature Provider (`v4/adapters/common/`).
Strict Causal Invariant (Lookahead 0%): all indicators for day t strictly originate from t-1 or earlier.
"""
from __future__ import annotations

import bisect
import logging
import os
from dataclasses import dataclass
from datetime import date, datetime, timedelta
from typing import Dict, Optional
from zoneinfo import ZoneInfo

import numpy as np
import pandas as pd

logger = logging.getLogger("korea_market.v4.adapters.common.dynamic_features")
_KST = ZoneInfo("Asia/Seoul")


def to_iso_date_str(d: object) -> str:
    """Normalizes a date/datetime/Timestamp/YYYYMMDD/ISO string to 'YYYY-MM-DD'."""
    if hasattr(d, "strftime"):
        return d.strftime("%Y-%m-%d")
    s = str(d).strip()
    if len(s) == 8 and s.isdigit():
        return f"{s[:4]}-{s[4:6]}-{s[6:8]}"
    return s[:10]


@dataclass(frozen=True, slots=True)
class SymbolDynamicFeatures:
    prior_atr20_pct: float
    prior_adto20: float


class DynamicFeatureProvider:
    """Caches and serves stock-level (ATR20, ADTO20) dynamic features with 0% lookahead."""

    def __init__(
        self,
        daily_file: str = "data/dataset_2y/daily_bars_2y.parquet",
        default_atr20_pct: float = 0.080,
        default_adto20: float = 10_000_000_000.0,
    ) -> None:
        self.daily_file = daily_file
        self.default_atr20_pct = default_atr20_pct
        self.default_adto20 = default_adto20

        self._stock_features_by_date: Dict[str, Dict[str, SymbolDynamicFeatures]] = {}
        self._sorted_stock_dates: list[str] = []
        self._latest_settled_stock_date: Optional[str] = None
        self._latest_settled_features: Dict[str, SymbolDynamicFeatures] = {}
        self._is_loaded: bool = False
        self._loaded_live_only: bool = False

    _to_date_str = staticmethod(to_iso_date_str)

    def load(self, live_only: bool = False, lookback_days: int = 60) -> None:
        if self._is_loaded:
            if live_only or not self._loaded_live_only:
                return
            self._stock_features_by_date.clear()
            self._sorted_stock_dates.clear()
        self._load_stock_features(live_only=live_only, lookback_days=lookback_days)
        self._loaded_live_only = live_only
        self._is_loaded = True

    def _read_recent_daily_parquet(self, cols: list[str], lookback_days: int) -> pd.DataFrame:
        try:
            import pyarrow.dataset as ds
            import pyarrow.types as patypes

            dataset = ds.dataset(self.daily_file, format="parquet")
            date_type = dataset.schema.field("date").type
            cutoff_date = (datetime.now(_KST) - timedelta(days=lookback_days)).date()
            if patypes.is_date(date_type):
                filt = ds.field("date") >= cutoff_date
            elif patypes.is_timestamp(date_type):
                filt = ds.field("date") >= pd.Timestamp(cutoff_date)
            else:
                filt = ds.field("date") >= cutoff_date.isoformat()
            df = dataset.to_table(columns=cols, filter=filt).to_pandas()
            if not df.empty:
                return df
        except Exception as exc:
            logger.debug("Predicate pushdown fallback for %s: %s", self.daily_file, exc)
        return pd.read_parquet(self.daily_file, columns=cols)

    def _load_stock_features(self, live_only: bool = False, lookback_days: int = 60) -> None:
        if not os.path.exists(self.daily_file):
            logger.warning("Daily file not found: %s", self.daily_file)
            return
        try:
            cols = ["date", "symbol", "high", "low", "close", "prev_close", "turnover", "adto20"]
            df = self._read_recent_daily_parquet(cols, lookback_days) if live_only else pd.read_parquet(self.daily_file, columns=cols)
            df["date_str"] = df["date"].map(self._to_date_str)
            df = df.sort_values(["symbol", "date_str"]).reset_index(drop=True)
            pc = df["prev_close"].fillna(df["close"])
            df["tr"] = np.maximum(df["high"] - df["low"], np.maximum(np.abs(df["high"] - pc), np.abs(df["low"] - pc)))
            g = df.groupby("symbol", sort=False)
            df["atr20"] = g["tr"].rolling(20, min_periods=5).mean().reset_index(level=0, drop=True)
            df["prior_atr20_pct"] = (g["atr20"].shift(1) / g["close"].shift(1)).replace([np.inf, -np.inf], np.nan)
            df["prior_adto20"] = g["adto20"].shift(1)
            if live_only:
                recent_dates = sorted(df["date_str"].unique())[-2:]
                clean = df[df["date_str"].isin(recent_dates)].dropna(subset=["prior_atr20_pct", "prior_adto20"])
            else:
                clean = df.dropna(subset=["prior_atr20_pct", "prior_adto20"])

            for d_str, sub in clean.groupby("date_str", sort=False):
                day_dict: Dict[str, SymbolDynamicFeatures] = {}
                for s, a, ad in zip(sub["symbol"].values, sub["prior_atr20_pct"].values, sub["prior_adto20"].values):
                    if np.isfinite(a) and a > 0.0 and np.isfinite(ad) and ad > 0.0:
                        day_dict[s] = SymbolDynamicFeatures(prior_atr20_pct=float(a), prior_adto20=float(ad))
                self._stock_features_by_date[d_str] = day_dict
            self._sorted_stock_dates = sorted(self._stock_features_by_date.keys())

            df["eod_atr20_pct"] = (df["atr20"] / df["close"]).replace([np.inf, -np.inf], np.nan)
            valid_last = df.dropna(subset=["eod_atr20_pct", "adto20", "close"])
            if not valid_last.empty:
                last_per_sym = valid_last.groupby("symbol", sort=False).last()
                self._latest_settled_features = {
                    str(s): SymbolDynamicFeatures(prior_atr20_pct=float(row["eod_atr20_pct"]), prior_adto20=float(row["adto20"]))
                    for s, row in last_per_sym.iterrows()
                    if np.isfinite(row["eod_atr20_pct"]) and row["eod_atr20_pct"] > 0.0 and np.isfinite(row["adto20"]) and row["adto20"] > 0.0
                }
                self._latest_settled_stock_date = str(last_per_sym["date_str"].max())
            else:
                self._latest_settled_features = {}
                self._latest_settled_stock_date = None
        except Exception as exc:
            logger.warning("Failed to load stock features from %s: %s", self.daily_file, exc)

    def get_stock_features(self, current_date: date | str, symbol: str) -> SymbolDynamicFeatures:
        if not self._is_loaded:
            self.load()
        d_str = self._to_date_str(current_date)
        day_dict = self._stock_features_by_date.get(d_str)
        if day_dict and symbol in day_dict:
            return day_dict[symbol]
        if self._latest_settled_stock_date and d_str > self._latest_settled_stock_date and symbol in self._latest_settled_features:
            return self._latest_settled_features[symbol]
        if self._sorted_stock_dates:
            idx = bisect.bisect_left(self._sorted_stock_dates, d_str)
            if idx > 0:
                prior_d = self._sorted_stock_dates[idx - 1]
                if prior_d in self._stock_features_by_date and symbol in self._stock_features_by_date[prior_d]:
                    return self._stock_features_by_date[prior_d][symbol]
        return SymbolDynamicFeatures(prior_atr20_pct=self.default_atr20_pct, prior_adto20=self.default_adto20)

    def get_day_stock_features(self, current_date: date | str) -> Dict[str, SymbolDynamicFeatures]:
        if not self._is_loaded:
            self.load()
        d_str = self._to_date_str(current_date)
        if d_str in self._stock_features_by_date:
            return self._stock_features_by_date[d_str]
        if self._latest_settled_stock_date and d_str > self._latest_settled_stock_date:
            return self._latest_settled_features
        if self._sorted_stock_dates:
            idx = bisect.bisect_left(self._sorted_stock_dates, d_str)
            if idx > 0:
                return self._stock_features_by_date.get(self._sorted_stock_dates[idx - 1], {})
        return {}
