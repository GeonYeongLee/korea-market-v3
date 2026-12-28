"""
Causal Point-in-Time Universe Screener Adapter for Korea Market v4 Backtesting.
Implements `IScreenerPort` strictly using bars with `dt < as_of` (0% 15:30 lookahead).
"""

from __future__ import annotations

import logging
from dataclasses import replace
from datetime import date, datetime, time
from pathlib import Path

from core.krx_symbols import load_market_map
from v4.adapters._symbol_filter import is_valid_krx_common_stock
from v4.adapters.backtest.market_data import BacktestMarketDataAdapter
from v4.adapters.backtest.parquet_loader import CurrentDayStore, DayBarIndex
from v4.interfaces import IScreenerPort
from v4.models import ScreenerCandidate, build_screener_candidate

logger = logging.getLogger("korea_market.v4.adapters.backtest.screener")


class BacktestScreenerAdapter(IScreenerPort):
    """Cross-sectional screener scanning `DayBarIndex` strictly before `as_of`."""

    def __init__(
        self,
        day_store: CurrentDayStore,
        market_data: BacktestMarketDataAdapter,
        *,
        data_dir: str | None = None,
    ) -> None:
        self.day_store = day_store
        self.market_data = market_data
        self.data_dir = data_dir or market_data.data_dir
        self._last_scan_key: tuple[datetime, int, frozenset[str]] | None = None
        self._last_scan_result: list[ScreenerCandidate] | None = None
        self._krx_open_cache: dict[tuple[date, str], float] = {}
        try:
            self._name_map: dict[str, str] = {
                str(s): (str(v.get("name", "")) if isinstance(v, dict) else str(v))
                for s, v in load_market_map().items()
            }
        except Exception:
            logger.debug(
                "Failed to load market map for screener name filtering; continuing without names",
                exc_info=True,
            )
            self._name_map = {}

    def _find_cutoff_row(self, day_idx: DayBarIndex, as_of: datetime) -> int:
        end_row = 0
        for m_dt in day_idx.sorted_minutes:
            if m_dt >= as_of:
                break
            _, sl_end = day_idx.get_minute_range(m_dt)
            end_row = max(end_row, sl_end)
        return end_row

    @staticmethod
    def _build_cand(
        sym: str,
        as_of: datetime,
        to_val: float,
        rank_idx: int,
        reg_open: dict[str, float],
        reg_high: dict[str, float],
        reg_low: dict[str, float],
        reg_close: dict[str, float],
        prev_closes: dict[str, float],
        features: dict[str, object],
    ) -> ScreenerCandidate:
        feat = features.get(sym)
        h60 = getattr(feat, "prev_60d_high", 0.0) if feat is not None else 0.0
        cand = build_screener_candidate(
            symbol=sym,
            as_of=as_of,
            turnover=to_val,
            turnover_rank=rank_idx,
            day_open=reg_open[sym],
            day_high=reg_high[sym],
            day_low=reg_low[sym],
            current_price=reg_close[sym],
            prev_close=prev_closes[sym],
            prev_60d_high=h60,
            is_nxt_eligible=getattr(feat, "is_nxt_eligible", None) if feat is not None else None,
        )
        if feat is not None:
            cand.metadata["prev_day_change_pct"] = float(getattr(feat, "prev_day_change_pct", 0.0))
            cand.metadata["prev_day_turnover"] = float(getattr(feat, "prev_day_turnover", 0.0))
            cand.metadata["prev_4d_ret"] = float(getattr(feat, "prev_4d_ret", 0.0))
            cand.metadata["prior_adto20"] = float(getattr(feat, "prior_adto20", 0.0))
            cand.metadata["prev_5d_ret"] = float(getattr(feat, "prev_5d_ret", 0.0))
            if getattr(feat, "is_prev_nxt_active", None) is not None:
                cand.metadata["is_prev_nxt_active"] = bool(feat.is_prev_nxt_active)
        return cand

    async def _scan_premarket_bars(
        self,
        day_idx: DayBarIndex,
        as_of: datetime,
        limit: int,
        extra_key: frozenset[str],
    ) -> list[ScreenerCandidate]:
        """Causal NXT premarket scan exposing strictly bars with `is_premarket` and `dt < as_of`."""
        end_row = self._find_cutoff_row(day_idx, as_of)
        if end_row <= 0:
            return []
        prev_closes = await self.market_data.get_prev_closes(as_of.date())
        features = await self.market_data.get_symbol_features(as_of.date())
        pm_to: dict[str, float] = {}
        pm_open: dict[str, float] = {}
        pm_high: dict[str, float] = {}
        pm_low: dict[str, float] = {}
        pm_close: dict[str, float] = {}
        for i in range(end_row):
            if not day_idx.is_pms[i]:
                continue
            sym = day_idx.syms[i]
            pm_to[sym] = pm_to.get(sym, 0.0) + day_idx.tos[i]
            o, h, lo, c = day_idx.opens[i], day_idx.highs[i], day_idx.lows[i], day_idx.closes[i]
            if o <= 0.0 or c <= 0.0:
                continue
            if sym not in pm_open:
                pm_open[sym] = o
            if sym not in pm_high:
                pm_high[sym] = h if h > 0.0 else max(o, c)
                pm_low[sym] = lo if lo > 0.0 else min(o, c)
            else:
                pm_high[sym] = max(pm_high[sym], h)
                if lo > 0.0 and (pm_low[sym] <= 0.0 or lo < pm_low[sym]):
                    pm_low[sym] = lo
            pm_close[sym] = c
        ranked = sorted(
            (
                (to_val, sym)
                for sym, to_val in pm_to.items()
                if to_val > 0.0
                and sym in pm_open
                and sym in pm_close
                and is_valid_krx_common_stock(sym, self._name_map.get(sym, ""))
                and prev_closes.get(sym, 0.0) > 0.0
            ),
            key=lambda item: (-item[0], item[1]),
        )
        out: list[ScreenerCandidate] = []
        for rank_idx, (to_val, sym) in enumerate(ranked, start=1):
            if rank_idx > limit and sym not in extra_key:
                continue
            cand = self._build_cand(
                sym, as_of, to_val, rank_idx,
                pm_open, pm_high, pm_low, pm_close, prev_closes, features,
            )
            cand.is_nxt_eligible = True
            cand.metadata["pm_turnover"] = to_val
            out.append(cand)
        return out

    async def _scan_preopen_opens(
        self,
        day_idx: DayBarIndex,
        as_of: datetime,
        extra_key: frozenset[str],
    ) -> list[ScreenerCandidate]:
        """Causal pre-open opening-auction scan exposing ONLY the `m_open` bar's `open` price."""
        if not extra_key:
            return []
        m_open = day_idx.market_open_time
        open_dt = datetime.combine(as_of.date(), m_open)
        start_i, end_i = day_idx.get_minute_range(open_dt)
        if end_i <= start_i:
            return []
        prev_closes = await self.market_data.get_prev_closes(as_of.date())
        features = await self.market_data.get_symbol_features(as_of.date())
        seen_open: dict[str, float] = {}
        for i in range(start_i, end_i):
            if day_idx.is_pms[i] or day_idx.dts[i].time() != m_open:
                continue
            sym = day_idx.syms[i]
            if sym not in extra_key or sym in seen_open:
                continue
            o = day_idx.opens[i]
            if day_idx.vols[i] > 0 and o > 0.0:
                seen_open[sym] = o
        out: list[ScreenerCandidate] = []
        rank_idx = 0
        for sym in sorted(extra_key):
            o = seen_open.get(sym, 0.0)
            pc = prev_closes.get(sym, 0.0)
            if o <= 0.0 or pc <= 0.0 or not is_valid_krx_common_stock(sym, self._name_map.get(sym, "")):
                continue
            rank_idx += 1
            px_map = {sym: o}
            out.append(
                self._build_cand(
                    sym, as_of, 0.0, rank_idx, px_map, px_map, px_map, px_map, prev_closes, features
                )
            )
        return out

    async def scan_universe(
        self,
        as_of: datetime,
        max_candidates: int = 30,
        extra_symbols: set[str] | None = None,
    ) -> list[ScreenerCandidate]:
        limit = max(1, int(max_candidates))
        extra_key = frozenset(extra_symbols) if extra_symbols else frozenset()
        cache_key = (as_of, limit, extra_key)
        if self._last_scan_key == cache_key and self._last_scan_result is not None:
            return [replace(c, metadata=dict(c.metadata)) for c in self._last_scan_result]

        d = as_of.date()
        day_idx = self.day_store.get(d)
        if day_idx is None:
            day_dir = str(Path(self.data_dir) / d.strftime("%Y%m%d"))
            day_idx = self.day_store.get_or_load(day_dir, d)
        if not day_idx.sorted_minutes:
            return []

        if as_of.time() < time(8, 50):
            out = await self._scan_premarket_bars(day_idx, as_of, limit, extra_key)
            self._last_scan_key = cache_key
            self._last_scan_result = [replace(c, metadata=dict(c.metadata)) for c in out]
            return out

        if as_of.time() < day_idx.market_open_time:
            out = await self._scan_preopen_opens(day_idx, as_of, extra_key)
            self._last_scan_key = cache_key
            self._last_scan_result = [replace(c, metadata=dict(c.metadata)) for c in out]
            return out

        end_row = self._find_cutoff_row(day_idx, as_of)
        if end_row <= 0:
            return []

        prev_closes = await self.market_data.get_prev_closes(d)
        features = await self.market_data.get_symbol_features(d)

        tot_to: dict[str, float] = {}
        reg_open: dict[str, float] = {}
        reg_high: dict[str, float] = {}
        reg_low: dict[str, float] = {}
        reg_close: dict[str, float] = {}

        for i in range(end_row):
            if day_idx.is_pms[i]:
                continue
            sym = day_idx.syms[i]
            tot_to[sym] = tot_to.get(sym, 0.0) + day_idx.tos[i]
            o, h, lo, c = day_idx.opens[i], day_idx.highs[i], day_idx.lows[i], day_idx.closes[i]
            if o <= 0.0 or c <= 0.0:
                continue
            if sym not in reg_open:
                reg_open[sym] = o
                reg_high[sym] = h if h > 0.0 else max(o, c)
                reg_low[sym] = lo if lo > 0.0 else min(o, c)
                reg_close[sym] = c
            else:
                reg_high[sym] = max(reg_high[sym], h)
                if lo > 0.0 and (reg_low[sym] <= 0.0 or lo < reg_low[sym]):
                    reg_low[sym] = lo
                reg_close[sym] = c

        ranked = sorted(
            (
                (to_val, sym)
                for sym, to_val in tot_to.items()
                if to_val > 0.0
                and sym in reg_open
                and is_valid_krx_common_stock(sym, self._name_map.get(sym, ""))
                and prev_closes.get(sym, 0.0) > 0.0
            ),
            key=lambda item: (-item[0], item[1]),
        )

        out = [
            self._build_cand(
                sym, as_of, to_val, rank_idx,
                reg_open, reg_high, reg_low, reg_close, prev_closes, features,
            )
            for rank_idx, (to_val, sym) in enumerate(ranked, start=1)
            if rank_idx <= limit or sym in extra_key
        ]
        self._last_scan_key = cache_key
        self._last_scan_result = [replace(c, metadata=dict(c.metadata)) for c in out]
        return out

    async def get_krx_open_price(self, symbol: str, as_of: datetime) -> float | None:
        """Returns first causal regular-session (>= market_open_time, vol > 0) bar open."""
        day_idx = self.day_store.get(as_of.date())
        if day_idx is None:
            return None
        m_open = day_idx.market_open_time
        if as_of.time() < m_open:
            return None
        ck = (as_of.date(), symbol)
        cached = self._krx_open_cache.get(ck)
        if cached is not None:
            return cached
        open_px = 0.0
        for m_dt in day_idx.sorted_minutes:
            if m_dt > as_of:
                break
            if m_dt.time() < m_open:
                continue
            start_i, end_i = day_idx.get_minute_range(m_dt)
            for i in range(start_i, end_i):
                if (
                    not day_idx.is_pms[i]
                    and day_idx.syms[i] == symbol
                    and day_idx.vols[i] > 0
                    and day_idx.opens[i] > 0.0
                ):
                    open_px = float(day_idx.opens[i])
                    break
            if open_px > 0.0:
                break
        if open_px > 0.0:
            self._krx_open_cache[ck] = open_px
            return open_px
        return None
