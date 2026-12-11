"""Live Session Calendar & t-1 Symbol Features Adapter (`v4/adapters/kis/kr_spot/market_data.py`)."""
from __future__ import annotations

import asyncio
import logging
import os
from datetime import date, datetime, time, timedelta
from typing import Any, Dict, Optional, Set, Tuple

from v4.adapters.common.dynamic_features import DynamicFeatureProvider
from v4.adapters.common.krx_symbols import get_krx_name_map, load_nxt_symbol_set, refresh_nxt_symbols
from v4.adapters.kis.kr_spot.venue import KisVenueResolver
from v4.core.models import SessionSchedule, SymbolFeatures
from v4.core.ports import IMarketDataPort

logger = logging.getLogger("korea_market.v4.adapters.kis.kr_spot.market_data")

LATE_OPEN_CALENDAR: Dict[date, Tuple[time, time]] = {
    date(2025, 11, 13): (time(10, 0), time(15, 30)),
    date(2026, 1, 2): (time(10, 0), time(15, 30)),
    date(2026, 11, 19): (time(10, 0), time(15, 30)),
}


def prev_weekday(d: date) -> date:
    wd = d.weekday()
    if wd == 0:
        return d - timedelta(days=3)
    if wd == 6:
        return d - timedelta(days=2)
    return d - timedelta(days=1)


def _parse_date(val: Any) -> Optional[date]:
    if val is None:
        return None
    if isinstance(val, datetime):
        return val.date()
    if isinstance(val, date):
        return val
    s = str(val).strip()
    if not s:
        return None
    try:
        if len(s) == 8 and s.isdigit():
            return date(int(s[:4]), int(s[4:6]), int(s[6:8]))
        if len(s) >= 10:
            return date.fromisoformat(s[:10])
    except ValueError:
        return None
    return None


class KisKrSpotMarketDataAdapter(IMarketDataPort):
    """Live KIS `IMarketDataPort` providing session schedule, causal t-1 ATR20/ADTO20, and NXT metadata."""

    def __init__(
        self,
        feature_provider: Optional[DynamicFeatureProvider] = None,
        nxt_file: Optional[str] = "data/metadata/nxt_symbols.json",
        daily_file: str = "data/dataset_2y/daily_bars_2y.parquet",
        market_map_path: str = "data/metadata/market_map.json",
        *,
        refresh_nxt: bool = True,
    ) -> None:
        self.feature_provider = feature_provider or DynamicFeatureProvider(daily_file=daily_file)
        self.market_map_path = market_map_path
        nxt_set: Optional[Set[str]] = None
        if refresh_nxt and nxt_file:
            try:
                nxt_set = refresh_nxt_symbols(nxt_file=nxt_file) or None
            except Exception as exc:
                logger.debug("refresh_nxt_symbols skipped: %s", exc)
        if not nxt_set:
            nxt_set = load_nxt_symbol_set(nxt_file)
        self.nxt_symbols: Optional[Set[str]] = nxt_set
        self.venue: KisVenueResolver = KisVenueResolver(self.nxt_symbols)
        self._parquet_max_date: Optional[date] = None
        self._stale_warned: Set[Tuple[date, date]] = set()
        self._features_loaded: bool = False
        self._prev_60d_highs: Dict[str, float] = {}

    def _check_parquet_staleness(self, d: date) -> bool:
        if self._parquet_max_date is None:
            return False
        expected_prev = prev_weekday(d)
        if self._parquet_max_date < expected_prev:
            warn_key = (self._parquet_max_date, expected_prev)
            if warn_key not in self._stale_warned:
                self._stale_warned.add(warn_key)
                logger.warning(
                    "STALE daily_bars_2y.parquet: max %s < expected %s (lag=%dd).",
                    self._parquet_max_date.isoformat(),
                    expected_prev.isoformat(),
                    (expected_prev - self._parquet_max_date).days,
                )
            return True
        return False

    def _ensure_features_loaded(self) -> None:
        if self._features_loaded:
            return
        self.feature_provider.load(live_only=True, lookback_days=60)
        try:
            get_krx_name_map(self.market_map_path)
        except Exception as exc:
            logger.debug("KRX symbol map warm-up skipped: %s", exc)

        if os.path.exists(self.feature_provider.daily_file):
            try:
                df = self.feature_provider._read_recent_daily_parquet(cols=["date", "symbol", "high"], lookback_days=120)
                if not df.empty:
                    date_strs = df["date"].map(self.feature_provider._to_date_str).dropna().unique()
                    parsed_dates = [dt for dt in (_parse_date(s) for s in date_strs) if dt is not None]
                    if parsed_dates:
                        self._parquet_max_date = max(parsed_dates)
                    if "symbol" in df.columns and "high" in df.columns:
                        df_h = df.sort_values(["symbol", "date"]).groupby("symbol", sort=False)["high"].apply(
                            lambda s: float(s.tail(60).max())
                        )
                        self._prev_60d_highs = {str(k): float(v) for k, v in df_h.items() if float(v) > 0.0}
            except Exception as exc:
                logger.warning("Failed checking parquet freshness for %s: %s", self.feature_provider.daily_file, exc)
        self._features_loaded = True

    @staticmethod
    def get_session_bounds(d: date) -> Tuple[time, time]:
        return LATE_OPEN_CALENDAR.get(d, (time(9, 0), time(15, 30)))

    async def get_session_schedule(self, d: date) -> SessionSchedule:
        m_open, m_close = self.get_session_bounds(d)
        return SessionSchedule(
            trade_date=d, market_open_time=m_open, market_close_time=m_close,
            premarket_open_time=time(8, 0) if m_open == time(9, 0) else None,
        )

    async def get_symbol_features(self, d: date) -> Dict[str, SymbolFeatures]:
        await asyncio.to_thread(self._ensure_features_loaded)
        is_stale = self._check_parquet_staleness(d)
        include_h60 = (not is_stale) and (self._parquet_max_date is None or self._parquet_max_date < d)
        dyn_feats = self.feature_provider.get_day_stock_features(d)
        nxt = self.nxt_symbols

        out: Dict[str, SymbolFeatures] = {}
        for sym, f in dyn_feats.items():
            nxt_flag = (sym in nxt) if nxt is not None else None
            out[sym] = SymbolFeatures(
                symbol=sym, prior_atr20_pct=f.prior_atr20_pct, prior_adto20=f.prior_adto20,
                prev_close=0.0,
                prev_60d_high=self._prev_60d_highs.get(sym, 0.0) if include_h60 else 0.0,
                venue_metadata={"is_nxt_eligible": nxt_flag} if nxt_flag is not None else {},
            )
        return out

    async def get_prev_closes(self, d: date) -> Dict[str, float]:
        await asyncio.to_thread(self._ensure_features_loaded)
        self._check_parquet_staleness(d)
        return {}


KisMarketDataAdapter = KisKrSpotMarketDataAdapter
