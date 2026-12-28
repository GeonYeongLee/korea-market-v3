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
import math
from datetime import date, datetime, time, timedelta
from pathlib import Path
from typing import Any

from adapters.kis.venue import KisVenueResolver
from core.dynamic_features import DynamicFeatureProvider
from core.krx_symbols import (
    DEFAULT_NXT_SYMBOLS_PATH,
    get_krx_name_map,
    load_nxt_symbol_set,
    refresh_nxt_symbols,
)
from core.utils import parse_date_opt
from engine.interfaces import IMarketDataPort, OrderBookSnapshot
from engine.market_models import LATE_OPEN_CALENDAR
from engine.models import SessionSchedule, SymbolFeatures

logger = logging.getLogger("korea_market.adapters.kis.market_data")


def prev_weekday(d: date) -> date:
    """Returns the immediately preceding weekday (Mon/Sun/Sat -> Fri; Tue-Fri -> d - 1 day)."""
    wd = d.weekday()
    if wd == 0:
        return d - timedelta(days=3)
    if wd == 6:
        return d - timedelta(days=2)
    return d - timedelta(days=1)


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
        nxt_file: str | None = DEFAULT_NXT_SYMBOLS_PATH,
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
        self._prev_day_stats: dict[str, tuple[float, float]] = {}
        self._prev_4d_rets: dict[str, float] = {}
        self._prev_5d_rets: dict[str, float] = {}
        self._prev_nxt_active: set[str] = set()
        self._prev_ks_trend_cache: dict[date, float | None] = {}
        self._prev_trading_date_cache: dict[date, date] = {}

    def _resolve_expected_prev_trading_date(self, d: date) -> date:
        if d in self._prev_trading_date_cache:
            return self._prev_trading_date_cache[d]
        if self._rest_client is not None:
            self._compute_prev_ks_trend(d)
            if d in self._prev_trading_date_cache:
                return self._prev_trading_date_cache[d]
        return prev_weekday(d)

    def _check_parquet_staleness(self, d: date) -> bool:
        """Returns True if daily parquet max date is older than expected prior trading day; logs WARNING."""
        if self._parquet_max_date is None:
            return False
        expected_prev = self._resolve_expected_prev_trading_date(d)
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
                import pyarrow.parquet as pq

                schema_cols = set(pq.ParquetFile(self.feature_provider.daily_file).schema_arrow.names)
                read_cols = [
                    c
                    for c in (
                        "date",
                        "symbol",
                        "high",
                        "close",
                        "prev_close",
                        "change_pct",
                        "turnover",
                        "is_nxt_active",
                    )
                    if c in schema_cols
                ]
                df = self.feature_provider._read_recent_daily_parquet(
                    cols=read_cols, lookback_days=120
                )
                if not df.empty:
                    date_strs = df["date"].map(self.feature_provider._to_date_str).dropna().unique()
                    parsed_dates = [
                        dt for dt in (parse_date_opt(s) for s in date_strs) if dt is not None
                    ]
                    if parsed_dates:
                        self._parquet_max_date = max(parsed_dates)
                    if "symbol" in df.columns and "high" in df.columns:
                        df_s = df.sort_values(["symbol", "date"])
                        grp_h = df_s.groupby("symbol", sort=False)["high"]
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
                        if "turnover" in df_s.columns and (
                            "change_pct" in df_s.columns
                            or ("close" in df_s.columns and "prev_close" in df_s.columns)
                        ):
                            last_rows = df_s.groupby("symbol", sort=False).last()
                            parsed_stats: dict[str, tuple[float, float]] = {}
                            for sym, row in last_rows.iterrows():
                                to_val = float(row["turnover"]) if row["turnover"] is not None else 0.0
                                if not math.isfinite(to_val) or to_val <= 0.0:
                                    continue
                                if "change_pct" in last_rows.columns:
                                    raw_chg = row["change_pct"]
                                    if raw_chg is None:
                                        continue
                                    chg_val = float(raw_chg)
                                else:
                                    pc_val = float(row["prev_close"]) if row["prev_close"] is not None else 0.0
                                    cl_val = float(row["close"]) if row["close"] is not None else 0.0
                                    if not (math.isfinite(pc_val) and math.isfinite(cl_val)) or pc_val <= 0.0:
                                        continue
                                    chg_val = (cl_val / pc_val - 1.0) * 100.0
                                if math.isfinite(chg_val):
                                    parsed_stats[str(sym)] = (chg_val, to_val)
                            self._prev_day_stats = parsed_stats
                    if "symbol" in df.columns and "close" in df.columns:
                        df_c = df.sort_values(["symbol", "date"])
                        parsed_p4d: dict[str, float] = {}
                        parsed_p5d: dict[str, float] = {}
                        for sym, s in df_c.groupby("symbol", sort=False)["close"]:
                            vals = s.dropna().tail(6)
                            if len(vals) >= 5:
                                c0, c1 = float(vals.iloc[-5]), float(vals.iloc[-1])
                                if math.isfinite(c0) and math.isfinite(c1) and c0 > 0.0 and c1 > 0.0:
                                    parsed_p4d[str(sym)] = (c1 / c0 - 1.0) * 100.0
                            if len(vals) >= 6:
                                c0, c1 = float(vals.iloc[-6]), float(vals.iloc[-1])
                                if math.isfinite(c0) and math.isfinite(c1) and c0 > 0.0 and c1 > 0.0:
                                    parsed_p5d[str(sym)] = (c1 / c0 - 1.0) * 100.0
                        self._prev_4d_rets = parsed_p4d
                        self._prev_5d_rets = parsed_p5d
                    if "symbol" in df.columns and "is_nxt_active" in df.columns:
                        df_n = df.sort_values(["symbol", "date"])
                        last_nxt = df_n.groupby("symbol", sort=False)["is_nxt_active"].last()
                        self._prev_nxt_active = {
                            str(k)
                            for k, v in last_nxt.items()
                            if v is not None
                            and (not isinstance(v, float) or math.isfinite(v))
                            and bool(v)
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

    def _compute_prev_ks_trend(self, d: date) -> float | None:
        """Strictly causal t-1 KOSPI 20d avg opening gap fraction via KIS FHKUP03500100."""
        if d in self._prev_ks_trend_cache:
            return self._prev_ks_trend_cache[d]
        cutoff_str = d.strftime("%Y%m%d")
        val: float | None = None
        if self._rest_client is not None:
            try:
                rows = self._rest_client.get_index_daily_bars("0001", 45)
                parsed: list[tuple[str, float, float]] = []
                for r in rows or []:
                    ds_val = str(r.get("stck_bsop_date") or "").strip()
                    if len(ds_val) != 8 or ds_val >= cutoff_str:
                        continue
                    oprc = float(r.get("bstp_nmix_oprc") or 0.0)
                    prpr = float(r.get("bstp_nmix_prpr") or 0.0)
                    if oprc > 0.0 and prpr > 0.0:
                        parsed.append((ds_val, oprc, prpr))
                parsed.sort(key=lambda x: x[0])
                if parsed:
                    last_td = parse_date_opt(parsed[-1][0])
                    if last_td is not None:
                        self._prev_trading_date_cache[d] = last_td
                if len(parsed) >= 21:
                    gaps = [
                        (parsed[i][1] / parsed[i - 1][2] - 1.0) * 100.0
                        for i in range(len(parsed) - 20, len(parsed))
                    ]
                    val = sum(gaps) / 20.0 / 100.0
            except Exception as exc:
                logger.warning("get_index_daily_bars failed for %s: %s", d, exc, exc_info=True)
        if val is None:
            idx_path = Path(self.feature_provider.daily_file).parent / "index_daily.parquet"
            if idx_path.is_file():
                try:
                    import pandas as pd

                    idf = pd.read_parquet(idx_path, columns=["date", "ks_trend"]).sort_values("date")
                    idf["_d"] = pd.to_datetime(idf["date"]).dt.date
                    prior = idf[idf["_d"] < d]
                    expected_prev = self._prev_trading_date_cache.get(d) or prev_weekday(d)
                    if not prior.empty and prior["_d"].iloc[-1] >= expected_prev:
                        raw = float(prior["ks_trend"].iloc[-1])
                        if math.isfinite(raw):
                            val = raw
                except Exception as exc:
                    logger.debug("index_daily.parquet fallback failed: %s", exc, exc_info=True)
        if val is not None:
            self._prev_ks_trend_cache[d] = val
        return val

    async def get_session_schedule(self, d: date) -> SessionSchedule:
        """Returns regular-session schedule and causal t-1 KOSPI trend."""
        m_open, m_close = self.get_session_bounds(d)
        prev_ks_trend = await asyncio.to_thread(self._compute_prev_ks_trend, d)
        return SessionSchedule(
            trade_date=d,
            market_open_time=m_open,
            market_close_time=m_close,
            premarket_open_time=time(8, 0) if m_open == time(9, 0) else None,
            prev_ks_trend=prev_ks_trend,
        )

    async def get_symbol_features(self, d: date) -> dict[str, SymbolFeatures]:
        """
        Returns causal t-1 ATR20/ADTO20 and NXT eligibility per symbol (`prev_close=0.0`).
        Live `prev_close` is intentionally left at `0.0` so `candidate_gate` fetches exact KRX
        15:30 `stck_sdpr` from KIS `inquire-price("J")` rather than `"UN"` daily parquet closes.
        """
        await asyncio.to_thread(self._ensure_features_loaded)
        is_stale = await asyncio.to_thread(self._check_parquet_staleness, d)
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
                prev_day_change_pct=(
                    self._prev_day_stats.get(sym, (0.0, 0.0))[0] if include_h60 else 0.0
                ),
                prev_day_turnover=(
                    self._prev_day_stats.get(sym, (0.0, 0.0))[1] if include_h60 else 0.0
                ),
                prev_4d_ret=(self._prev_4d_rets.get(sym, 0.0) if include_h60 else 0.0),
                prev_5d_ret=(self._prev_5d_rets.get(sym, 0.0) if include_h60 else 0.0),
                is_prev_nxt_active=(
                    ((sym in nxt) if nxt is not None else False) or (sym in self._prev_nxt_active)
                    if (include_h60 and self._prev_nxt_active)
                    else ((sym in nxt) if nxt is not None else None)
                ),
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
        await asyncio.to_thread(self._check_parquet_staleness, d)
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
