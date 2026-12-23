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
from v4.models import ScreenerCandidate, build_screener_candidate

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

    async def _resolve_prev_day_stats(
        self, symbol: str, features: dict[str, Any], trade_date_str: str
    ) -> tuple[float, float]:
        feat = features.get(symbol)
        if feat is not None and feat.prev_day_turnover > 0.0:
            return feat.prev_day_change_pct, feat.prev_day_turnover
        try:
            bars = await asyncio.to_thread(self.client.get_daily_bars, symbol, 5, "J")
            rows = sorted(
                [
                    (
                        str(r.get("stck_bsop_date") or "").strip(),
                        safe_float(r.get("stck_clpr")),
                        safe_float(r.get("acml_tr_pbmn")),
                    )
                    for r in bars
                ],
                key=lambda x: x[0],
                reverse=True,
            )
            prior = [r for r in rows if len(r[0]) == 8 and r[0] < trade_date_str and r[1] > 0.0]
            if len(prior) >= 2 and prior[1][1] > 0.0:
                chg = (prior[0][1] / prior[1][1] - 1.0) * 100.0
                return chg, prior[0][2]
        except Exception as exc:
            logger.debug("prev_day_stats fallback failed for %s: %s", symbol, exc, exc_info=True)
        return 0.0, 0.0

    async def _quote_to_candidate(
        self,
        sym: str,
        name: str,
        as_of: datetime,
        date_str: str,
        features: dict[str, Any],
        *,
        un_to: float = 0.0,
        cp_hint: float = 0.0,
        turnover_rank: int = 0,
        resolve_prev_stats: bool = False,
    ) -> ScreenerCandidate | None:
        try:
            quote = await asyncio.to_thread(self.client.get_current_price, sym, "J")
        except (OSError, RuntimeError, ValueError, TypeError, KeyError) as exc:
            logger.warning("get_current_price(%s, 'J') failed: %s", sym, exc, exc_info=True)
            return None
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
            return None
        j_to = safe_float(quote.get("acml_tr_pbmn"))
        turnover = max(un_to, j_to) if un_to > 0.0 else j_to
        h60 = await self._resolve_prev_60d_high(sym, features, date_str)
        cand = build_screener_candidate(
            symbol=sym,
            name=name or str(quote.get("hts_kor_isnm") or "").strip(),
            as_of=as_of,
            turnover=turnover,
            turnover_rank=turnover_rank,
            day_open=d_open,
            day_high=d_high,
            day_low=d_low,
            current_price=cp,
            prev_close=pc,
            prev_60d_high=h60,
            is_nxt_eligible=self.venue.is_nxt(sym),
        )
        feat = features.get(sym)
        if resolve_prev_stats:
            p_chg, p_to = await self._resolve_prev_day_stats(sym, features, date_str)
            cand.metadata["prev_day_change_pct"] = p_chg
            cand.metadata["prev_day_turnover"] = p_to
        elif feat is not None:
            cand.metadata["prev_day_change_pct"] = feat.prev_day_change_pct
            cand.metadata["prev_day_turnover"] = feat.prev_day_turnover
        return cand

    async def scan_universe(
        self,
        as_of: datetime,
        max_candidates: int = 30,
        extra_symbols: set[str] | None = None,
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
        extra_set = set(extra_symbols) if extra_symbols else set()
        surveyed: list[ScreenerCandidate] = []
        for sym, name, un_to, cp_hint in filtered[:max_scan]:
            cand = await self._quote_to_candidate(
                sym,
                name,
                as_of,
                date_str,
                features,
                un_to=un_to,
                cp_hint=cp_hint,
                resolve_prev_stats=(sym in extra_set),
            )
            if cand is not None:
                surveyed.append(cand)

        surveyed.sort(key=lambda c: (-c.turnover, c.symbol))
        out = surveyed[:target_n]
        included_syms = set()
        for rank, cand in enumerate(out, start=1):
            cand.turnover_rank = rank
            included_syms.add(cand.symbol)
        if extra_set:
            extra_idx = 1
            for sym in sorted(extra_set):
                if sym in included_syms or not is_valid_krx_common_stock(sym):
                    continue
                cand = await self._quote_to_candidate(
                    sym,
                    "",
                    as_of,
                    date_str,
                    features,
                    turnover_rank=target_n + extra_idx,
                    resolve_prev_stats=True,
                )
                if cand is not None:
                    out.append(cand)
                    included_syms.add(sym)
                    extra_idx += 1
        return out
