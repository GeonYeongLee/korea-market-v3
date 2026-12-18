"""
Live Session Calendar & t-1 Symbol Features Adapter for Korea Market v4.
Implements `IMarketDataPort` using `LATE_OPEN_CALENDAR` (zero KIS API calls),
`DynamicFeatureProvider` with `live_only=True` (ATR20/ADTO20), weekday parquet
staleness detection, and NXT eligibility metadata.

Live `prev_close` is intentionally NEVER sourced from `daily_bars_2y.parquet`,
because the daily parquet stores KIS `"UN"` after-hours/NXT closes which can
diverge materially from the official KRX 15:30 reference price (`stck_sdpr`),
including ex-dividend/split adjustments. Instead, live `prev_close` comes
exclusively from KIS `inquire-price("J")` `stck_sdpr` (cached per symbol in
memory by `candidate_gate`).
"""

from __future__ import annotations

import asyncio
import logging
from datetime import date, datetime, time, timedelta
from pathlib import Path
from typing import Any

from core.dynamic_features import DynamicFeatureProvider
from core.krx_symbols import get_krx_name_map, load_nxt_symbol_set, refresh_nxt_symbols
from v4.adapters.kis.venue import KisVenueResolver
from v4.interfaces import IMarketDataPort, OrderBookSnapshot
from v4.models import SessionSchedule, SymbolFeatures

logger = logging.getLogger("korea_market.v4.adapters.kis.market_data")

LATE_OPEN_CALENDAR: dict[date, tuple[time, time]] = {
    date(2025, 11, 13): (time(10, 0), time(16, 30)),
    date(2026, 1, 2): (time(10, 0), time(15, 30)),
    date(2026, 11, 19): (time(10, 0), time(16, 30)),
}


def prev_weekday(d: date) -> date:
    """Returns the immediately preceding weekday (Mon/Sun/Sat -> Fri; Tue-Fri -> d - 1 day)."""
    wd = d.weekday()
    if wd == 0:
        return d - timedelta(days=3)
    if wd == 6:
        return d - timedelta(days=2)
    return d - timedelta(days=1)


def _parse_date(val: Any) -> date | None:
    """Parses date/datetime/YYYYMMDD/YYYY-MM-DD into a `date`, returning None if invalid."""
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


class KisMarketDataAdapter(IMarketDataPort):
    """
    Live `IMarketDataPort` providing session schedule, `live_only` t-1 ATR20/ADTO20 features,
    and NXT metadata.

    Live `prev_close` is deliberately omitted (`{}` / `0.0`) so `candidate_gate` resolves the
    exact legal KRX 15:30 reference price (`stck_sdpr`) from KIS `inquire-price("J")` once per
    unique candidate rather than leaking `"UN"` after-hours/NXT closes from `daily_bars_2y.parquet`.
    """

    def __init__(
        self,
        feature_provider: DynamicFeatureProvider | None = None,
        nxt_file: str | None = "data/metadata/nxt_symbols.json",
        daily_file: str = "data/dataset_2y/daily_bars_2y.parquet",
        rest_client: Any = None,
    ) -> None:
        self._rest_client = rest_client
        self.feature_provider = feature_provider or DynamicFeatureProvider(daily_file=daily_file)
        nxt_set: set[str] | None = None
        try:
            refreshed = refresh_nxt_symbols()
            if refreshed:
                nxt_set = refreshed
        except Exception as exc:
            logger.debug(
                f"refresh_nxt_symbols failed; falling back to local file: {exc}", exc_info=True
            )
        if not nxt_set:
            nxt_set = load_nxt_symbol_set(nxt_file)
        self.nxt_symbols: set[str] | None = nxt_set
        self.venue: KisVenueResolver = KisVenueResolver(self.nxt_symbols)
        self._parquet_max_date: date | None = None
        self._stale_warned: set[tuple[date, date]] = set()
        self._features_loaded: bool = False
        self._prev_60d_highs: dict[str, float] = {}
        self._prev_20d_highs: dict[str, float] = {}

    def _check_parquet_staleness(self, d: date) -> bool:
        """Returns True if daily parquet max date is older than expected prior weekday; logs WARNING."""
        if self._parquet_max_date is None:
            return False
        expected_prev = prev_weekday(d)
        if self._parquet_max_date < expected_prev:
            warn_key = (self._parquet_max_date, expected_prev)
            if warn_key not in self._stale_warned:
                self._stale_warned.add(warn_key)
                gap_days = (expected_prev - self._parquet_max_date).days
                logger.warning(
                    "STALE daily_bars_2y.parquet detected: parquet max %s < expected prior weekday %s "
                    "(lag=%d calendar day(s)). ATR20/ADTO20 features may be stale "
                    "(live prev_close always comes from KIS inquire-price('J') stck_sdpr).",
                    self._parquet_max_date.isoformat(),
                    expected_prev.isoformat(),
                    gap_days,
                )
            return True
        return False

    def _ensure_features_loaded(self) -> None:
        if self._features_loaded:
            return
        self.feature_provider.load(live_only=True, lookback_days=60)
        try:
            get_krx_name_map()
        except Exception as exc:
            logger.debug(f"KRX symbol map warm-up skipped: {exc}", exc_info=True)

        if Path(self.feature_provider.daily_file).exists():
            try:
                df = self.feature_provider._read_recent_daily_parquet(
                    cols=["date", "symbol", "high"], lookback_days=120
                )
                if not df.empty:
                    date_strs = df["date"].map(self.feature_provider._to_date_str).dropna().unique()
                    parsed_dates = [
                        dt for dt in (_parse_date(s) for s in date_strs) if dt is not None
                    ]
                    if parsed_dates:
                        self._parquet_max_date = max(parsed_dates)
                    if "symbol" in df.columns and "high" in df.columns:
                        grp_h = df.sort_values(["symbol", "date"]).groupby("symbol", sort=False)["high"]
                        self._prev_60d_highs = {
                            str(k): float(v)
                            for k, v in grp_h.apply(lambda s: float(s.tail(60).max())).items()
                            if float(v) > 0.0
                        }
                        self._prev_20d_highs = {
                            str(k): float(v)
                            for k, v in grp_h.apply(lambda s: float(s.tail(20).max())).items()
                            if float(v) > 0.0
                        }
            except Exception as exc:
                logger.warning(
                    f"Failed to check parquet freshness for {self.feature_provider.daily_file}: {exc}",
                    exc_info=True,
                )
        self._features_loaded = True

    @staticmethod
    def get_session_bounds(d: date) -> tuple[time, time]:
        """Returns `(market_open_time, market_close_time)` for trading date `d`."""
        return LATE_OPEN_CALENDAR.get(d, (time(9, 0), time(15, 30)))

    async def get_session_schedule(self, d: date) -> SessionSchedule:
        """Returns regular-session open/close schedule purely from `LATE_OPEN_CALENDAR` (0 API calls)."""
        m_open, m_close = self.get_session_bounds(d)
        return SessionSchedule(
            trade_date=d,
            market_open_time=m_open,
            market_close_time=m_close,
            premarket_open_time=time(8, 0) if m_open == time(9, 0) else None,
        )

    async def get_symbol_features(self, d: date) -> dict[str, SymbolFeatures]:
        """
        Returns causal t-1 ATR20/ADTO20 and NXT eligibility per symbol (`prev_close=0.0`).
        Live `prev_close` is intentionally left at `0.0` so `candidate_gate` fetches exact KRX
        15:30 `stck_sdpr` from KIS `inquire-price("J")` rather than `"UN"` daily parquet closes.
        """
        await asyncio.to_thread(self._ensure_features_loaded)
        is_stale = self._check_parquet_staleness(d)
        include_h60 = (not is_stale) and (
            self._parquet_max_date is None or self._parquet_max_date < d
        )
        dyn_feats = self.feature_provider.get_day_stock_features(d)
        nxt = self.nxt_symbols

        return {
            sym: SymbolFeatures(
                symbol=sym,
                prior_atr20_pct=f.prior_atr20_pct,
                prior_adto20=f.prior_adto20,
                prev_close=0.0,
                is_nxt_eligible=(sym in nxt) if nxt is not None else None,
                prev_60d_high=self._prev_60d_highs.get(sym, 0.0) if include_h60 else 0.0,
                prev_20d_high=self._prev_20d_highs.get(sym, 0.0) if include_h60 else 0.0,
            )
            for sym, f in dyn_feats.items()
        }

    async def get_prev_closes(self, d: date) -> dict[str, float]:
        """
        Returns `{}` in live mode so `candidate_gate` resolves exact KRX 15:30 `stck_sdpr`
        via KIS `inquire-price("J")` once per unique candidate and caches it for the day,
        preventing `"UN"` after-hours/NXT closes in `daily_bars_2y.parquet` from leaking.
        Still checks daily parquet freshness to surface ATR20/ADTO20 staleness warnings.
        """
        await asyncio.to_thread(self._ensure_features_loaded)
        self._check_parquet_staleness(d)
        return {}

    async def get_orderbook(self, symbol: str, as_of: datetime) -> OrderBookSnapshot | None:
        """Fetch the live 10-level book via KIS `inquire-asking-price-exp-ccn` (J division)."""
        client = self._rest_client
        if client is None:
            return None
        try:
            raw = await asyncio.to_thread(client.get_orderbook, symbol, "J")
        except Exception as exc:  # telemetry must never block the order path
            logger.debug("get_orderbook(%s) failed: %s", symbol, exc, exc_info=True)
            return None
        if not raw:
            return None

        def _level(prefix: str, i: int) -> tuple[float, float]:
            # KIS book keys: askp1/askp_rsqn1, bidp1/bidp_rsqn1 (no extra suffix).
            try:
                px = float(raw.get(f"{prefix}{i}", 0.0) or 0.0)
                qty = float(raw.get(f"{prefix}_rsqn{i}", 0.0) or 0.0)
            except (TypeError, ValueError):
                return (0.0, 0.0)
            return (px, qty)

        asks = tuple(lvl for i in range(1, 11) if (lvl := _level("askp", i)) and lvl[0] > 0.0)
        bids = tuple(lvl for i in range(1, 11) if (lvl := _level("bidp", i))[0] > 0.0)
        if not asks and not bids:
            return None
        return OrderBookSnapshot(symbol=symbol, dt=as_of, asks=asks, bids=bids, source="kis_ccpn_J")
