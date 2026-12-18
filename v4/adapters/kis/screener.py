"""
KIS Live Cross-Sectional Universe Screener Adapter for Korea Market v4.
Implements `IScreenerPort` using `get_volume_rank(UN)`, shared `is_valid_krx_common_stock`,
strict `"J"` regular-session OHLC (`get_current_price(sym, "J")`), and causal `prev_60d_high`.
"""

from __future__ import annotations

import asyncio
import logging
from datetime import datetime
from typing import Any

from core.rest_client import KISRestClient
from v4.adapters._symbol_filter import is_valid_krx_common_stock
from v4.adapters.kis._parsers import safe_float
from v4.adapters.kis.market_data import KisMarketDataAdapter
from v4.adapters.kis.venue import KisVenueResolver
from v4.interfaces import IScreenerPort
from v4.models import ScreenerCandidate

logger = logging.getLogger("korea_market.v4.adapters.kis.screener")


class KisScreenerAdapter(IScreenerPort):
    """Live KIS REST cross-sectional scanner matching BacktestScreenerAdapter parity."""

    def __init__(
        self,
        client: KISRestClient,
        market_data: KisMarketDataAdapter,
        venue: KisVenueResolver | None = None,
        *,
        top_quote_limit: int = 20,
    ) -> None:
        self.client = client
        self.market_data = market_data
        self.venue = venue or market_data.venue
        self.top_quote_limit = int(top_quote_limit)
        self._daily_60d_cache: dict[tuple[str, str], float] = {}

    async def _resolve_prev_60d_high(
        self, symbol: str, features: dict[str, Any], trade_date_str: str
    ) -> float:
        feat = features.get(symbol)
        if feat is not None and feat.prev_60d_high > 0.0:
            return feat.prev_60d_high
        key = (trade_date_str, symbol)
        if key in self._daily_60d_cache:
            return self._daily_60d_cache[key]
        try:
            bars = await asyncio.to_thread(self.client.get_daily_bars, symbol, 90, "J")
            valid_rows = [
                (str(row.get("stck_bsop_date") or "").strip(), safe_float(row.get("stck_hgpr")))
                for row in bars
            ]
            highs = [
                hp
                for dt_s, hp in sorted(valid_rows, key=lambda x: x[0], reverse=True)
                if len(dt_s) == 8 and dt_s < trade_date_str and hp > 0.0
            ][:60]
            val = max(highs) if highs else 0.0
        except Exception as exc:
            logger.debug("get_daily_bars fallback failed for %s: %s", symbol, exc, exc_info=True)
            val = 0.0
        self._daily_60d_cache[key] = val
        return val

    async def scan_universe(
        self, as_of: datetime, max_candidates: int = 30
    ) -> list[ScreenerCandidate]:
        raw_items = await asyncio.to_thread(
            self.client.get_volume_rank, "0000", "3", "UN", "0000101101"
        )
        if not raw_items:
            return []

        filtered: list[tuple[str, str, float, float]] = []
        for item in raw_items:
            sym = (
                str(item.get("mksc_shrn_iscd") or item.get("stck_shrn_iscd") or "").strip().zfill(6)
            )
            name = str(item.get("hts_kor_isnm") or "").strip()
            if not is_valid_krx_common_stock(sym, name):
                continue
            to_val = safe_float(item.get("_tot_to") or item.get("acml_tr_pbmn"))
            if to_val > 0.0 and to_val < 100_000_000.0 and "_tot_to" not in item:
                to_val *= 1_000_000.0
            cp_hint = safe_float(item.get("stck_prpr"))
            if to_val > 0.0:
                filtered.append((sym, name, to_val, cp_hint))

        filtered.sort(key=lambda r: (-r[2], r[0]))
        target_n = max(1, int(max_candidates))
        # Quote-lookup cap only (not a success-count stop): widen so the J-turnover
        # rerank below sees enough UN-ranked candidates to fill `max_candidates`.
        max_scan = max(60, target_n, int(self.top_quote_limit))

        features = await self.market_data.get_symbol_features(as_of.date())
        date_str = as_of.strftime("%Y%m%d")
        surveyed: list[ScreenerCandidate] = []
        for sym, name, un_to, cp_hint in filtered[:max_scan]:
            try:
                quote = await asyncio.to_thread(self.client.get_current_price, sym, "J")
            except Exception as exc:
                logger.warning("get_current_price(%s, 'J') failed: %s", sym, exc, exc_info=True)
                continue

            d_open = safe_float(quote.get("stck_oprc"))
            d_high = safe_float(quote.get("stck_hgpr"))
            d_low = safe_float(quote.get("stck_lwpr"))
            cp = safe_float(quote.get("stck_prpr")) or cp_hint
            pc = safe_float(quote.get("stck_sdpr"))
            if pc <= 0.0 and cp > 0.0:
                vrss = safe_float(quote.get("prdy_vrss"))
                if (cp - vrss) > 0.0:
                    pc = cp - vrss
            if d_open <= 0.0 or cp <= 0.0 or pc <= 0.0:
                continue

            # Consolidated (UN) turnover drives rerank when available (matching parquet); J as fallback/floor.
            j_to = safe_float(quote.get("acml_tr_pbmn"))
            turnover = max(un_to, j_to) if un_to > 0.0 else j_to
            rng = d_high - d_low
            u_shadow = (d_high - max(d_open, cp)) / rng if rng > 0.0 else 0.0
            l_shadow = (min(d_open, cp) - d_low) / rng if rng > 0.0 else 0.0
            h60 = await self._resolve_prev_60d_high(sym, features, date_str)
            ratio_60d = (cp / h60) if h60 > 0.0 else 0.0
            surveyed.append(
                ScreenerCandidate(
                    symbol=sym,
                    name=name,
                    as_of=as_of,
                    turnover=turnover,
                    turnover_rank=0,
                    day_open=d_open,
                    day_high=d_high,
                    day_low=d_low,
                    current_price=cp,
                    prev_close=pc,
                    change_pct=(cp - pc) / pc * 100.0,
                    body_ret=(cp - d_open) / d_open * 100.0,
                    upper_shadow=max(0.0, u_shadow),
                    lower_shadow=max(0.0, l_shadow),
                    prev_60d_high=h60,
                    ratio_60d=ratio_60d,
                    is_nxt_eligible=self.venue.is_nxt(sym),
                )
            )

        surveyed.sort(key=lambda c: (-c.turnover, c.symbol))
        out = surveyed[:target_n]
        for rank, cand in enumerate(out, start=1):
            cand.turnover_rank = rank
        return out
