"""
Parquet Dynamic Features & Session Schedule Adapter for Korea Market v4.
Implements `IMarketDataPort` by reusing `DynamicFeatureProvider`,
`daily_bars_2y.parquet` `prev_close`, optional `nxt_symbols.json`,
and `10:00` late-open day detection.
"""

from __future__ import annotations

from datetime import date, datetime, time, timedelta
from pathlib import Path

from adapters.backtest.feature_loader import (
    choose_cutoff,
    overlay_krx_regular_prev_closes,
    populate_features_and_prev_closes,
    populate_prev_closes,
    read_filtered_daily,
)
from adapters.backtest.parquet_loader import (
    CurrentDayStore,
    detect_session_times,
    list_trading_dates,
    parse_date_arg,
    resolve_data_dir,
)
from core.dynamic_features import DynamicFeatureProvider
from core.krx_symbols import DEFAULT_NXT_SYMBOLS_PATH, load_nxt_symbol_set as load_nxt_symbols
from engine.interfaces import IMarketDataPort, OrderBookSnapshot
from engine.models import SessionSchedule, SymbolFeatures


class BacktestMarketDataAdapter(IMarketDataPort):
    """Point-in-time historical t-1 features, prev_close, and session open/close port."""

    def __init__(
        self,
        data_dir: str | None = None,
        daily_file: str = "data/dataset_2y/daily_bars_2y.parquet",
        nxt_file: str | None = DEFAULT_NXT_SYMBOLS_PATH,
        start_date: date | str | None = None,
        end_date: date | str | None = None,
        feature_provider: DynamicFeatureProvider | None = None,
        day_store: CurrentDayStore | None = None,
        use_krx_regular_close: bool = True,
    ) -> None:
        self.data_dir = resolve_data_dir(data_dir)
        self.daily_file = daily_file
        self.start_date = parse_date_arg(start_date)
        self.end_date = parse_date_arg(end_date)
        self.day_store = day_store
        self.use_krx_regular_close = bool(use_krx_regular_close)

        self._external_feature_provider = feature_provider is not None
        self.feature_provider = feature_provider or DynamicFeatureProvider(daily_file=daily_file)
        self.nxt_symbols: set[str] | None = load_nxt_symbols(nxt_file)

        self._prev_closes_by_date: dict[str, dict[str, float]] = {}
        self._prev_60d_high_by_date: dict[str, dict[str, float]] = {}
        self._prev_20d_high_by_date: dict[str, dict[str, float]] = {}
        self._prev_day_stats_by_date: dict[str, dict[str, tuple[float, float]]] = {}
        self._prev_4d_ret_by_date: dict[str, dict[str, float]] = {}
        self._prev_5d_ret_by_date: dict[str, dict[str, float]] = {}
        self._prev_nxt_active_by_date: dict[str, dict[str, bool]] = {}
        self._has_nxt_col: bool = False
        self._prev_ks_trend_by_date: dict[str, float] | None = None
        self._last_feat_date: date | None = None
        self._last_feat_dict: dict[str, SymbolFeatures] | None = None
        self._session_bounds: dict[date, tuple[time, time]] = {}
        self._loaded_cutoff: date | None = None
        self._features_loaded: bool = False
        self._all_trading_dates: list[date] | None = None
        self._krx_overlaid_dates: set[date] = set()

    def _apply_krx_regular_overlay(
        self, target_date: date | None = None, full_range: bool = False
    ) -> None:
        if not self.use_krx_regular_close:
            return
        if self._all_trading_dates is None:
            self._all_trading_dates = list_trading_dates(self.data_dir)
        if full_range:
            self._krx_overlaid_dates.clear()
            dates = [
                d
                for d in self._all_trading_dates
                if (self.start_date is None or d >= self.start_date)
                and (self.end_date is None or d <= self.end_date)
            ]
            if target_date is not None and target_date not in dates:
                dates.append(target_date)
            processed = overlay_krx_regular_prev_closes(
                self.data_dir,
                self._prev_closes_by_date,
                target_dates=dates,
                all_trading_dates=self._all_trading_dates,
            )
            self._krx_overlaid_dates.update(processed)
            return
        if target_date is not None and target_date not in self._krx_overlaid_dates:
            processed = overlay_krx_regular_prev_closes(
                self.data_dir,
                self._prev_closes_by_date,
                target_dates=[target_date],
                all_trading_dates=self._all_trading_dates,
            )
            self._krx_overlaid_dates.update(processed)

    def _ensure_loaded(self, target_date: date | None = None) -> None:
        need_reload = not self._features_loaded
        if (
            not need_reload
            and not self._external_feature_provider
            and target_date is not None
            and self._loaded_cutoff is not None
            and target_date < self._loaded_cutoff + timedelta(days=100)
        ):
            need_reload = True
        if not need_reload:
            self._apply_krx_regular_overlay(target_date=target_date, full_range=False)
            return

        if self._external_feature_provider:
            if not self.feature_provider._is_loaded:
                self.feature_provider._load_stock_features(live_only=False)
                self.feature_provider._is_loaded = True
            cutoff = (self.start_date - timedelta(days=5)) if self.start_date else None
            df_pc = read_filtered_daily(
                self.daily_file, ["date", "symbol", "prev_close"], cutoff, self.end_date
            )
            populate_prev_closes(df_pc, self._prev_closes_by_date)
            self._apply_krx_regular_overlay(target_date=target_date, full_range=True)
            self._loaded_cutoff = cutoff
            self._features_loaded = True
            return

        cutoff = choose_cutoff(self.daily_file, self.start_date, target_date)
        cols = [
            "date", "symbol", "high", "low", "close", "prev_close",
            "change_pct", "turnover", "adto20", "is_nxt_active",
        ]
        df = read_filtered_daily(self.daily_file, cols, cutoff, self.end_date)
        self._has_nxt_col = "is_nxt_active" in df.columns
        populate_features_and_prev_closes(
            df,
            self.feature_provider,
            self._prev_closes_by_date,
            self._prev_60d_high_by_date,
            self._prev_20d_high_by_date,
            self._prev_day_stats_by_date,
            self._prev_4d_ret_by_date,
            self._prev_5d_ret_by_date,
            self._prev_nxt_active_by_date,
        )
        self._last_feat_date = None
        self._last_feat_dict = None
        self._apply_krx_regular_overlay(target_date=target_date, full_range=True)
        self._loaded_cutoff = cutoff
        self._features_loaded = True

    def _get_session_bounds(self, d: date) -> tuple[time, time]:
        cached = self._session_bounds.get(d)
        if cached is not None:
            return cached
        if self.day_store is not None:
            day_idx = self.day_store.get(d)
            if day_idx is not None:
                bounds = (day_idx.market_open_time, day_idx.market_close_time)
                self._session_bounds[d] = bounds
                return bounds
        day_dir = str(Path(self.data_dir) / d.strftime("%Y%m%d"))
        if Path(day_dir).is_dir():
            if self.day_store is not None:
                day_idx = self.day_store.get_or_load(day_dir, d)
                bounds = (day_idx.market_open_time, day_idx.market_close_time)
            else:
                bounds = detect_session_times(day_dir, d)
        else:
            bounds = (time(9, 0), time(15, 30))
        self._session_bounds[d] = bounds
        return bounds

    def _get_prev_ks_trend(self, d: date) -> float | None:
        if self._prev_ks_trend_by_date is None:
            self._prev_ks_trend_by_date = {}
            idx_path = Path(self.daily_file).parent / "index_daily.parquet"
            if idx_path.is_file():
                import math

                import pandas as pd

                idf = pd.read_parquet(idx_path, columns=["date", "ks_trend"]).sort_values("date")
                shifted = idf["ks_trend"].shift(1)
                for ds_val, tr_val in zip(
                    pd.to_datetime(idf["date"]).dt.strftime("%Y-%m-%d").tolist(),
                    shifted.tolist(),
                    strict=True,
                ):
                    if tr_val is not None and math.isfinite(float(tr_val)):
                        self._prev_ks_trend_by_date[ds_val] = float(tr_val)
        return self._prev_ks_trend_by_date.get(d.strftime("%Y-%m-%d"))

    async def get_session_schedule(self, d: date) -> SessionSchedule:
        m_open, m_close = self._get_session_bounds(d)
        return SessionSchedule(
            trade_date=d,
            market_open_time=m_open,
            market_close_time=m_close,
            premarket_open_time=time(8, 0) if m_open == time(9, 0) else None,
            prev_ks_trend=self._get_prev_ks_trend(d),
        )

    async def get_prev_closes(self, d: date) -> dict[str, float]:
        self._ensure_loaded(d)
        return dict(self._prev_closes_by_date.get(d.strftime("%Y-%m-%d"), {}))

    async def get_symbol_features(self, d: date) -> dict[str, SymbolFeatures]:
        self._ensure_loaded(d)
        if self._last_feat_date == d and self._last_feat_dict is not None:
            return self._last_feat_dict
        d_str = d.strftime("%Y-%m-%d")
        dyn_feats = self.feature_provider.get_day_stock_features(d)
        prev_closes = self._prev_closes_by_date.get(d_str, {})
        prev_60d_highs = self._prev_60d_high_by_date.get(d_str, {})
        prev_20d_highs = self._prev_20d_high_by_date.get(d_str, {})
        prev_day_stats = self._prev_day_stats_by_date.get(d_str, {})
        prev_4d_rets = self._prev_4d_ret_by_date.get(d_str, {})
        prev_5d_rets = self._prev_5d_ret_by_date.get(d_str, {})
        prev_nxt_map = self._prev_nxt_active_by_date.get(d_str, {})
        nxt = self.nxt_symbols

        out: dict[str, SymbolFeatures] = {}
        for sym in dict.fromkeys((*dyn_feats, *prev_closes)):
            f = dyn_feats.get(sym)
            p_chg, p_to = prev_day_stats.get(sym, (0.0, 0.0))
            out[sym] = SymbolFeatures(
                symbol=sym,
                prior_atr20_pct=f.prior_atr20_pct if f is not None else 0.0,
                prior_adto20=f.prior_adto20 if f is not None else 0.0,
                prev_close=prev_closes.get(sym, 0.0),
                is_nxt_eligible=(sym in nxt) if nxt is not None else None,
                prev_60d_high=prev_60d_highs.get(sym, 0.0),
                prev_20d_high=prev_20d_highs.get(sym, 0.0),
                prev_day_change_pct=p_chg,
                prev_day_turnover=p_to,
                prev_4d_ret=float(prev_4d_rets.get(sym, 0.0)),
                prev_5d_ret=float(prev_5d_rets.get(sym, 0.0)),
                is_prev_nxt_active=bool(prev_nxt_map.get(sym, False)) if self._has_nxt_col else None,
            )
        self._last_feat_date = d
        self._last_feat_dict = out
        return out

    async def get_orderbook(self, symbol: str, as_of: datetime) -> OrderBookSnapshot | None:
        """Backtest has no order book (1m OHLC only) — always None (no-op path)."""
        _ = (symbol, as_of)
        return None
