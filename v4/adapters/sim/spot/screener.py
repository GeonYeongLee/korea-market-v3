"""Causal Point-in-Time Universe Screener Adapter (`v4/adapters/sim/spot/screener.py`)."""
from __future__ import annotations

import os
from dataclasses import replace
from datetime import datetime
from typing import Dict, List, Optional, Tuple

from v4.adapters.common._symbol_filter import is_valid_krx_common_stock
from v4.adapters.common.krx_symbols import load_market_map
from v4.adapters.sim.spot._dates import ensure_kst
from v4.adapters.sim.spot.market_data import SimSpotMarketDataAdapter
from v4.adapters.sim.spot.parquet_loader import CurrentDayStore, DayBarIndex
from v4.core.models import ScreenerCandidate
from v4.core.ports import IScreenerPort


class SimSpotScreenerAdapter(IScreenerPort):
    """Cross-sectional screener scanning `DayBarIndex` strictly before `as_of`."""

    def __init__(
        self,
        day_store: CurrentDayStore,
        market_data: SimSpotMarketDataAdapter,
        *,
        data_dir: Optional[str] = None,
        market_map_path: str = "data/metadata/market_map.json",
    ) -> None:
        self.day_store = day_store
        self.market_data = market_data
        self.data_dir = data_dir or market_data.data_dir
        self._last_scan_key: Optional[Tuple[datetime, int]] = None
        self._last_scan_result: Optional[List[ScreenerCandidate]] = None
        try:
            self._name_map: Dict[str, str] = {
                str(s): (str(v.get("name", "")) if isinstance(v, dict) else str(v))
                for s, v in load_market_map(market_map_path).items()
            }
        except Exception:
            self._name_map = {}

    def _find_cutoff_row(self, day_idx: DayBarIndex, as_of: datetime) -> int:
        end_row = 0
        for m_dt in day_idx.sorted_minutes:
            if m_dt >= as_of:
                break
            _, sl_end = day_idx.get_minute_range(m_dt)
            if sl_end > end_row:
                end_row = sl_end
        return end_row

    async def scan_universe(self, as_of: datetime, max_candidates: int = 30) -> List[ScreenerCandidate]:
        as_of_kst = ensure_kst(as_of)
        limit = max(1, int(max_candidates))
        cache_key = (as_of_kst, limit)
        if self._last_scan_key == cache_key and self._last_scan_result is not None:
            return [replace(c, metadata=dict(c.metadata)) for c in self._last_scan_result]

        d = as_of_kst.date()
        day_idx = self.day_store.get(d)
        if day_idx is None:
            day_dir = os.path.join(self.data_dir, d.strftime("%Y%m%d"))
            day_idx = self.day_store.get_or_load(day_dir, d)
        if not day_idx.sorted_minutes:
            return []

        end_row = self._find_cutoff_row(day_idx, as_of_kst)
        if end_row <= 0:
            return []

        prev_closes = await self.market_data.get_prev_closes(d)
        features = await self.market_data.get_symbol_features(d)
        syms, opens, highs, lows, closes, tos, is_pms = (
            day_idx.syms, day_idx.opens, day_idx.highs, day_idx.lows, day_idx.closes, day_idx.tos, day_idx.is_pms
        )

        tot_to: Dict[str, float] = {}
        reg_open: Dict[str, float] = {}
        reg_high: Dict[str, float] = {}
        reg_low: Dict[str, float] = {}
        reg_close: Dict[str, float] = {}

        for i in range(end_row):
            sym = syms[i]
            tot_to[sym] = tot_to.get(sym, 0.0) + tos[i]
            if is_pms[i]:
                continue
            o, h, l, c = opens[i], highs[i], lows[i], closes[i]
            if o <= 0.0 or c <= 0.0:
                continue
            if sym not in reg_open:
                reg_open[sym] = o
                reg_high[sym] = h if h > 0.0 else max(o, c)
                reg_low[sym] = l if l > 0.0 else min(o, c)
                reg_close[sym] = c
            else:
                if h > reg_high[sym]:
                    reg_high[sym] = h
                if l > 0.0 and (reg_low[sym] <= 0.0 or l < reg_low[sym]):
                    reg_low[sym] = l
                reg_close[sym] = c

        ranked: List[tuple[float, str]] = []
        for sym, to_val in tot_to.items():
            if to_val <= 0.0 or sym not in reg_open:
                continue
            if not is_valid_krx_common_stock(sym, self._name_map.get(sym, "")):
                continue
            if prev_closes.get(sym, 0.0) <= 0.0:
                continue
            ranked.append((to_val, sym))
        ranked.sort(key=lambda item: (-item[0], item[1]))

        out: List[ScreenerCandidate] = []
        for rank_idx, (to_val, sym) in enumerate(ranked[:limit], start=1):
            pc = prev_closes[sym]
            d_open, d_high, d_low, cp = reg_open[sym], reg_high[sym], reg_low[sym], reg_close[sym]
            rng = d_high - d_low
            u_shadow = (d_high - max(d_open, cp)) / rng if rng > 0.0 else 0.0
            l_shadow = (min(d_open, cp) - d_low) / rng if rng > 0.0 else 0.0
            feat = features.get(sym)
            h60 = feat.prev_60d_high if feat is not None else 0.0
            nxt_flag = feat.venue_metadata.get("is_nxt_eligible") if feat is not None else None
            out.append(
                ScreenerCandidate(
                    symbol=sym, as_of=as_of_kst, turnover=to_val, turnover_rank=rank_idx,
                    day_open=d_open, day_high=d_high, day_low=d_low, current_price=cp, prev_close=pc,
                    change_pct=(cp - pc) / pc * 100.0, body_ret=(cp - d_open) / d_open * 100.0,
                    upper_shadow=max(0.0, u_shadow), lower_shadow=max(0.0, l_shadow),
                    prev_60d_high=h60, ratio_60d=(cp / h60) if h60 > 0.0 else 0.0,
                    venue_metadata={"is_nxt_eligible": nxt_flag} if nxt_flag is not None else {},
                )
            )
        self._last_scan_key = cache_key
        self._last_scan_result = [replace(c, metadata=dict(c.metadata)) for c in out]
        return out


BacktestScreenerAdapter = SimSpotScreenerAdapter
