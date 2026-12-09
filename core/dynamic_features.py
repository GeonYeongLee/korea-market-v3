"""
Dynamic Feature Provider for Korea Market v4.
Provides causal stock-level volatility (ATR20) and liquidity (ADTO20) features.
Strict Causal Invariant (Lookahead 0%): All indicators for day t strictly
originate from day t-1 or earlier.
"""

from __future__ import annotations

import logging
from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

import numpy as np
import pandas as pd

logger = logging.getLogger("korea_market.core.dynamic_features")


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
    """
    Caches and serves stock-level (ATR20, ADTO20) dynamic features
    with guaranteed 0% lookahead.
    """

    def __init__(
        self,
        daily_file: str = "data/dataset_2y/daily_bars_2y.parquet",
        default_atr20_pct: float = 0.080,
        default_adto20: float = 10_000_000_000.0,
    ) -> None:
        self.daily_file = daily_file
        self.default_atr20_pct = default_atr20_pct
        self.default_adto20 = default_adto20

        self._stock_features_by_date: dict[str, dict[str, SymbolDynamicFeatures]] = {}
        self._sorted_stock_dates: list[str] = []
        self._latest_settled_stock_date: str | None = None
        self._latest_settled_features: dict[str, SymbolDynamicFeatures] = {}
        self._is_loaded: bool = False
        self._loaded_live_only: bool = False

    _to_date_str = staticmethod(to_iso_date_str)

    def load(self, live_only: bool = False, lookback_days: int = 60) -> None:
        """Precomputes dynamic features with strict shift(1) lookahead guard.

        When live_only=True, only reads a trailing lookback window and computes
        _latest_settled_features without iterating thousands of historical dates.
        """
        if self._is_loaded:
            if live_only or not self._loaded_live_only:
                return
            # Upgrade from live_only cache to full historical cache if requested
            self._stock_features_by_date.clear()
            self._sorted_stock_dates.clear()

        self._load_stock_features(live_only=live_only, lookback_days=lookback_days)
        self._loaded_live_only = live_only
        self._is_loaded = True

    def _read_recent_daily_parquet(self, cols: list[str], lookback_days: int) -> pd.DataFrame:
        """Reads only the trailing `lookback_days` window via pyarrow predicate pushdown."""
        pyarrow = None  # guard for the second except clause if the import fails
        try:
            import pyarrow
            import pyarrow.dataset as ds
            import pyarrow.types as patypes

            dataset = ds.dataset(self.daily_file, format="parquet")
            date_type = dataset.schema.field("date").type
            # KRX market dates are KST; a host-local "today" would shift the window near midnight.
            cutoff_date = (
                datetime.now(timezone(timedelta(hours=9))) - timedelta(days=lookback_days)
            ).date()

            if patypes.is_date(date_type):
                filt = ds.field("date") >= cutoff_date
            elif patypes.is_timestamp(date_type):
                filt = ds.field("date") >= pd.Timestamp(cutoff_date)
            else:
                filt = ds.field("date") >= cutoff_date.isoformat()

            df = dataset.to_table(columns=cols, filter=filt).to_pandas()
            if not df.empty:
                return df
        except (
            ImportError,
            OSError,
            ValueError,
            KeyError,
            AttributeError,
            TypeError,
            RuntimeError,
            NotImplementedError,
        ) as e:
            logger.debug(
                f"Predicate pushdown fallback to full read for {self.daily_file}: {e}",
                exc_info=True,
            )
        except pyarrow.lib.ArrowException as e:
            # Second clause so `pyarrow` is only referenced when its import
            # succeeded (a single tuple referencing `pyarrow.lib` would raise
            # NameError if the import itself failed). Covers bare
            # ArrowException subclasses (ArrowCapacityError etc.) that are
            # not covered by the widened builtins above.
            logger.debug(
                f"Predicate pushdown fallback to full read for {self.daily_file}: {e}",
                exc_info=True,
            )
        return pd.read_parquet(self.daily_file, columns=cols)

    def _load_stock_features(self, live_only: bool = False, lookback_days: int = 60) -> None:
        if not Path(self.daily_file).exists():
            logger.warning(f"Daily file not found: {self.daily_file}")
            return

        try:
            cols = ["date", "symbol", "high", "low", "close", "prev_close", "turnover", "adto20"]
            if live_only:
                df = self._read_recent_daily_parquet(cols=cols, lookback_days=lookback_days)
            else:
                df = pd.read_parquet(self.daily_file, columns=cols)
            df["date_str"] = df["date"].map(self._to_date_str)
            df = df.sort_values(["symbol", "date_str"]).reset_index(drop=True)

            # True Range: max(H-L, |H-PC|, |L-PC|)
            pc = df["prev_close"].fillna(df["close"])
            tr = np.maximum(
                df["high"] - df["low"], np.maximum(np.abs(df["high"] - pc), np.abs(df["low"] - pc))
            )
            df["tr"] = tr

            # Groupby rolling 20 days
            g = df.groupby("symbol", sort=False)
            df["atr20"] = g["tr"].rolling(20, min_periods=5).mean().reset_index(level=0, drop=True)

            if live_only:
                # Populate at most the latest 2 trading dates for same-day T parity, skipping 50-year history iteration
                prior_atr = g["atr20"].shift(1)
                prior_close = g["close"].shift(1)
                df["prior_atr20_pct"] = (prior_atr / prior_close).replace([np.inf, -np.inf], np.nan)
                df["prior_adto20"] = g["adto20"].shift(1)
                recent_dates = sorted(df["date_str"].unique())[-2:]
                clean = df[df["date_str"].isin(recent_dates)].dropna(
                    subset=["prior_atr20_pct", "prior_adto20"]
                )
            else:
                # Strict Lookahead 0%: shift(1) relative to day t
                prior_atr = g["atr20"].shift(1)
                prior_close = g["close"].shift(1)
                df["prior_atr20_pct"] = (prior_atr / prior_close).replace([np.inf, -np.inf], np.nan)
                df["prior_adto20"] = g["adto20"].shift(1)
                clean = df.dropna(subset=["prior_atr20_pct", "prior_adto20"])

            for d_str, sub in clean.groupby("date_str", sort=False):
                syms = sub["symbol"].values
                atrs = sub["prior_atr20_pct"].values
                adtos = sub["prior_adto20"].values
                day_dict: dict[str, SymbolDynamicFeatures] = {}
                for s, a, ad in zip(syms, atrs, adtos, strict=True):
                    if np.isfinite(a) and a > 0.0 and np.isfinite(ad) and ad > 0.0:
                        day_dict[s] = SymbolDynamicFeatures(
                            prior_atr20_pct=float(a), prior_adto20=float(ad)
                        )
                self._stock_features_by_date[d_str] = day_dict

            self._sorted_stock_dates = sorted(self._stock_features_by_date.keys())

            # Point-in-Time EOD Settled snapshot per symbol:
            # The unshifted settled metrics as of the latest completed bar in dataset.
            # When trading on day T > latest_settled_stock_date (e.g. today in live trading),
            # the prior metrics for day T are mathematically the unshifted settled EOD metrics of the latest completed bar!
            df["eod_atr20_pct"] = (df["atr20"] / df["close"]).replace([np.inf, -np.inf], np.nan)
            valid_last = df.dropna(subset=["eod_atr20_pct", "adto20", "close"])
            if not valid_last.empty:
                last_per_sym = valid_last.groupby("symbol", sort=False).last()
                self._latest_settled_features = {}
                for s, row in last_per_sym.iterrows():
                    a = row["eod_atr20_pct"]
                    ad = row["adto20"]
                    if np.isfinite(a) and a > 0.0 and np.isfinite(ad) and ad > 0.0:
                        self._latest_settled_features[str(s)] = SymbolDynamicFeatures(
                            prior_atr20_pct=float(a), prior_adto20=float(ad)
                        )
                self._latest_settled_stock_date = str(last_per_sym["date_str"].max())
            else:
                self._latest_settled_features = {}
                self._latest_settled_stock_date = None

            logger.info(
                f"Loaded stock dynamic features ({'live_only' if live_only else 'full'}) for "
                f"{len(self._stock_features_by_date)} trading dates. "
                f"Latest settled EOD date: {self._latest_settled_stock_date} ({len(self._latest_settled_features)} symbols)."
            )
        except Exception as e:
            logger.warning(
                f"Failed to load stock features from {self.daily_file}: {e}", exc_info=True
            )

    def get_stock_features(self, current_date: date | str, symbol: str) -> SymbolDynamicFeatures:
        """
        Returns SymbolDynamicFeatures for symbol on current_date, with Point-in-Time (As-Of) resolution.
        If current_date is today (live trading) and not yet in the historical dataset,
        it automatically resolves to the latest settled EOD values (T-1) without requiring today's row!
        """
        if not self._is_loaded:
            self.load()
        d_str = self._to_date_str(current_date)
        day_dict = self._stock_features_by_date.get(d_str)
        if day_dict and symbol in day_dict:
            return day_dict[symbol]

        # Point-in-Time Forward Lookup: If querying day T > latest completed date in file
        if (
            self._latest_settled_stock_date
            and d_str > self._latest_settled_stock_date
            and symbol in self._latest_settled_features
        ):
            return self._latest_settled_features[symbol]

        # Point-in-Time Historical Lookup: If querying a weekend/holiday or date between historical dates
        if self._sorted_stock_dates:
            import bisect

            idx = bisect.bisect_left(self._sorted_stock_dates, d_str)
            if idx > 0:
                prior_d = self._sorted_stock_dates[idx - 1]
                if (
                    prior_d in self._stock_features_by_date
                    and symbol in self._stock_features_by_date[prior_d]
                ):
                    return self._stock_features_by_date[prior_d][symbol]

        return SymbolDynamicFeatures(
            prior_atr20_pct=self.default_atr20_pct, prior_adto20=self.default_adto20
        )

    def get_day_stock_features(self, current_date: date | str) -> dict[str, SymbolDynamicFeatures]:
        """Returns full dictionary of symbol dynamic features for current_date with Point-in-Time support."""
        if not self._is_loaded:
            self.load()
        d_str = self._to_date_str(current_date)
        if d_str in self._stock_features_by_date:
            return self._stock_features_by_date[d_str]

        # Point-in-Time Forward Lookup for live trading day
        if self._latest_settled_stock_date and d_str > self._latest_settled_stock_date:
            return self._latest_settled_features

        if self._sorted_stock_dates:
            import bisect

            idx = bisect.bisect_left(self._sorted_stock_dates, d_str)
            if idx > 0:
                prior_d = self._sorted_stock_dates[idx - 1]
                return self._stock_features_by_date.get(prior_d, {})

        return {}
