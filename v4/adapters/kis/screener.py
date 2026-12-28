"""
KIS Live Cross-Sectional Universe Screener Adapter for Korea Market v4.
Implements `IScreenerPort` using `get_volume_rank(UN)`, shared `is_valid_krx_common_stock`,
strict `"J"` regular-session OHLC (`get_current_price(sym, "J")`), and causal `prev_60d_high`.
"""

from __future__ import annotations

import asyncio
import logging
from datetime import datetime, time
from typing import Any

from core.rest_client import KISRestClient
from v4.adapters._symbol_filter import is_valid_krx_common_stock
from v4.adapters.kis._parsers import safe_float
from v4.adapters.kis.market_data import KisMarketDataAdapter
from v4.adapters.kis.venue import KisVenueResolver
from v4.interfaces import IScreenerPort
from v4.models import ScreenerCandidate, build_screener_candidate

logger = logging.getLogger("korea_market.v4.adapters.kis.screener")


def _signed_vrss(raw_vrss: Any, raw_sign: Any) -> float:
    """Applies KIS diff sign code (`4`=하한, `5`=하락) when `vrss` arrives unsigned."""
    vrss = safe_float(raw_vrss)
    if str(raw_sign or "").strip() in ("4", "5") and vrss > 0.0:
        return -vrss
    return vrss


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
        self.market_open_time: time = time(9, 0)

    def set_market_open_time(self, open_time: time) -> None:
        self.market_open_time = open_time

    async def get_krx_open_price(self, symbol: str, as_of: datetime) -> float | None:
        """Returns confirmed KRX regular-session open (`FHKST01010100` `"J"` `stck_oprc`)."""
        if as_of.time() < self.market_open_time:
            return None
        try:
            j_out = await asyncio.to_thread(self.client.get_current_price, symbol, "J") or {}
        except Exception as exc:
            logger.warning("get_krx_open_price(%s, J) failed: %s", symbol, exc, exc_info=True)
            return None
        if safe_float(j_out.get("stck_prpr")) <= 0.0 or safe_float(j_out.get("acml_vol")) <= 0.0:
            return None
        open_px = safe_float(j_out.get("stck_oprc"))
        return open_px if open_px > 0.0 else None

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

    async def _resolve_prev_open_stats(
        self, symbol: str, features: dict[str, Any], trade_date_str: str
    ) -> tuple[float, float]:
        """Returns causal `(prev_4d_ret, prior_adto20)` from features with `get_daily_bars` fallback."""
        feat = features.get(symbol)
        p4d = float(getattr(feat, "prev_4d_ret", 0.0)) if feat is not None else 0.0
        adto = float(getattr(feat, "prior_adto20", 0.0)) if feat is not None else 0.0
        if p4d != 0.0 and adto > 0.0:
            return p4d, adto
        try:
            bars = await asyncio.to_thread(self.client.get_daily_bars, symbol, 30, "J")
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
            if p4d == 0.0 and len(prior) >= 5 and prior[4][1] > 0.0:
                p4d = (prior[0][1] / prior[4][1] - 1.0) * 100.0
            if adto <= 0.0 and prior:
                tos = [r[2] for r in prior[:20] if r[2] > 0.0]
                if tos:
                    adto = sum(tos) / len(tos)
        except Exception as exc:
            logger.debug("prev_open_stats fallback failed for %s: %s", symbol, exc, exc_info=True)
        return p4d, adto

    async def _scan_preopen_expected_opens(
        self, as_of: datetime, extra_symbols: set[str] | None
    ) -> list[ScreenerCandidate]:
        """Pre-open (08:58~08:59) expected-open scan using `FHKST01010200` `output2`."""
        if not extra_symbols:
            return []
        features = await self.market_data.get_symbol_features(as_of.date())
        prev_closes = await self.market_data.get_prev_closes(as_of.date())
        date_str = as_of.strftime("%Y%m%d")
        out: list[ScreenerCandidate] = []
        rank_idx = 0
        for sym in sorted(extra_symbols):
            if not is_valid_krx_common_stock(sym):
                continue
            try:
                exp = await asyncio.to_thread(self.client.get_expected_open_price, sym, "J")
            except (OSError, RuntimeError, ValueError, TypeError, KeyError) as exc:
                logger.warning("get_expected_open_price(%s, 'J') failed: %s", sym, exc, exc_info=True)
                continue
            exp_px = safe_float(exp.get("antc_cnpr"))
            if exp_px <= 0.0:
                continue
            vrss = _signed_vrss(exp.get("antc_cntg_vrss"), exp.get("antc_cntg_vrss_sign"))
            exp_vol = safe_float(exp.get("antc_vol"))
            pc = safe_float(exp.get("stck_sdpr"))
            if pc <= 0.0:
                pc = float(prev_closes.get(sym, 0.0) or 0.0)
            if pc <= 0.0 and (exp_px - vrss) > 0.0:
                pc = exp_px - vrss
            if pc <= 0.0:
                try:
                    q = await asyncio.to_thread(self.client.get_current_price, sym, "J")
                    pc = safe_float(q.get("stck_sdpr"))
                except (OSError, RuntimeError, ValueError, TypeError, KeyError):
                    pc = 0.0
            if pc <= 0.0:
                continue
            p4d, adto = await self._resolve_prev_open_stats(sym, features, date_str)
            rank_idx += 1
            cand = build_screener_candidate(
                symbol=sym,
                as_of=as_of,
                turnover=max(0.0, exp_px * exp_vol),
                turnover_rank=rank_idx,
                day_open=exp_px,
                day_high=exp_px,
                day_low=exp_px,
                current_price=exp_px,
                prev_close=pc,
                prev_60d_high=0.0,
                is_nxt_eligible=self.venue.is_nxt(sym),
            )
            cand.metadata["prev_4d_ret"] = p4d
            cand.metadata["prior_adto20"] = adto
            out.append(cand)
        return out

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
        resolve_h60: bool = True,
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
            vrss = _signed_vrss(quote.get("prdy_vrss"), quote.get("prdy_vrss_sign"))
            if (cp - vrss) > 0.0:
                pc = cp - vrss
        if d_open <= 0.0 or cp <= 0.0 or pc <= 0.0:
            return None
        j_to = safe_float(quote.get("acml_tr_pbmn"))
        turnover = max(un_to, j_to) if un_to > 0.0 else j_to
        h60 = (
            await self._resolve_prev_60d_high(sym, features, date_str)
            if resolve_h60
            else float(getattr(features.get(sym), "prev_60d_high", 0.0) or 0.0)
        )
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
        if feat is not None:
            cand.metadata["prev_4d_ret"] = feat.prev_4d_ret
            cand.metadata["prior_adto20"] = feat.prior_adto20
            cand.metadata["prev_5d_ret"] = feat.prev_5d_ret
            if feat.is_prev_nxt_active is not None:
                cand.metadata["is_prev_nxt_active"] = bool(feat.is_prev_nxt_active)
        return cand

    async def _scan_nxt_premarket(
        self, as_of: datetime, max_candidates: int
    ) -> list[ScreenerCandidate]:
        """NXT premarket (08:00~08:49) scan via 4-band `volume-rank('NX')` + `inquire-price('NX')`."""
        merged: dict[str, tuple[str, float]] = {}
        for mkt in ("0001", "1001"):
            for p1, p2 in (("2000", "25000"), ("25001", "")):
                try:
                    rows = await asyncio.to_thread(
                        self.client.get_volume_rank, mkt, "3", "NX", "0000101101", p1, p2
                    )
                except (OSError, RuntimeError, ValueError, TypeError, KeyError) as exc:
                    logger.warning("get_volume_rank(%s, 'NX', %s~%s) failed: %s", mkt, p1, p2, exc)
                    continue
                for item in rows or []:
                    sym = (
                        str(item.get("mksc_shrn_iscd") or item.get("stck_shrn_iscd") or "")
                        .strip()
                        .zfill(6)
                    )
                    name = str(item.get("hts_kor_isnm") or "").strip()
                    if not is_valid_krx_common_stock(sym, name):
                        continue
                    to_val = safe_float(item.get("_tot_to") or item.get("acml_tr_pbmn"))
                    if to_val <= 0.0:
                        continue
                    prev = merged.get(sym)
                    if prev is None or to_val > prev[1]:
                        merged[sym] = (name, to_val)
        ranked = sorted(merged.items(), key=lambda kv: (-kv[1][1], kv[0]))[: max(1, int(max_candidates))]
        out: list[ScreenerCandidate] = []
        for rank_idx, (sym, (name, to_val)) in enumerate(ranked, start=1):
            if to_val < 150_000_000.0 and rank_idx > 20:
                continue
            try:
                q = await asyncio.to_thread(self.client.get_current_price, sym, "NX")
            except (OSError, RuntimeError, ValueError, TypeError, KeyError) as exc:
                logger.warning("get_current_price(%s, 'NX') failed: %s", sym, exc, exc_info=True)
                continue
            d_open = safe_float(q.get("stck_oprc"))
            d_high = safe_float(q.get("stck_hgpr"))
            d_low = safe_float(q.get("stck_lwpr"))
            cp = safe_float(q.get("stck_prpr"))
            pc = safe_float(q.get("stck_sdpr"))
            if d_open <= 0.0 or cp <= 0.0 or pc <= 0.0:
                continue
            nx_to = max(to_val, safe_float(q.get("acml_tr_pbmn")))
            cand = build_screener_candidate(
                symbol=sym,
                name=name or str(q.get("hts_kor_isnm") or "").strip(),
                as_of=as_of,
                turnover=nx_to,
                turnover_rank=rank_idx,
                day_open=d_open,
                day_high=d_high,
                day_low=d_low,
                current_price=cp,
                prev_close=pc,
                prev_60d_high=0.0,
                is_nxt_eligible=True,
            )
            cand.metadata["pm_turnover"] = nx_to
            out.append(cand)
        return out

    async def _scan_regular_top100_krx(
        self, as_of: datetime, max_candidates: int
    ) -> list[ScreenerCandidate]:
        """Broad Top-100 KRX-only turnover scan (4 `volume-rank('J')` bands) for `krx_open_panic_mr`."""
        merged: dict[str, tuple[str, float, float]] = {}
        for mkt in ("0001", "1001"):
            for p1, p2 in (("2000", "15000"), ("15001", "")):
                try:
                    rows = await asyncio.to_thread(
                        self.client.get_volume_rank, mkt, "3", "J", "0000101101", p1, p2
                    )
                except (OSError, RuntimeError, ValueError, TypeError, KeyError) as exc:
                    logger.warning("get_volume_rank(%s, 'J', %s~%s) failed: %s", mkt, p1, p2, exc)
                    continue
                for item in rows or []:
                    sym = (
                        str(item.get("mksc_shrn_iscd") or item.get("stck_shrn_iscd") or "")
                        .strip()
                        .zfill(6)
                    )
                    name = str(item.get("hts_kor_isnm") or "").strip()
                    if not is_valid_krx_common_stock(sym, name):
                        continue
                    to_val = safe_float(item.get("acml_tr_pbmn"))
                    cp_hint = safe_float(item.get("stck_prpr"))
                    if to_val > 0.0 and (sym not in merged or to_val > merged[sym][1]):
                        merged[sym] = (name, to_val, cp_hint)
        ranked = sorted(merged.items(), key=lambda kv: (-kv[1][1], kv[0]))[: max(1, int(max_candidates))]
        features = await self.market_data.get_symbol_features(as_of.date())
        date_str = as_of.strftime("%Y%m%d")
        out: list[ScreenerCandidate] = []
        for rank_idx, (sym, (name, j_to, cp_hint)) in enumerate(ranked, start=1):
            feat = features.get(sym)
            if self.venue.is_nxt(sym) or (feat is not None and feat.is_prev_nxt_active is True):
                continue
            p5d = float(getattr(feat, "prev_5d_ret", 0.0)) if feat is not None else 0.0
            if p5d != 0.0 and p5d > -4.0:
                continue
            cand = await self._quote_to_candidate(
                sym,
                name,
                as_of,
                date_str,
                features,
                un_to=j_to,
                cp_hint=cp_hint,
                turnover_rank=rank_idx,
                resolve_h60=False,
            )
            if cand is None:
                continue
            opening_gap = (
                (cand.day_open / cand.prev_close - 1.0) * 100.0 if cand.prev_close > 0.0 else 0.0
            )
            if p5d == 0.0 and opening_gap <= -3.5:
                try:
                    bars = await asyncio.to_thread(self.client.get_daily_bars, sym, 15, "J")
                    prior = sorted(
                        [
                            (str(r.get("stck_bsop_date") or "").strip(), safe_float(r.get("stck_clpr")))
                            for r in bars or []
                            if len(str(r.get("stck_bsop_date") or "").strip()) == 8
                            and str(r.get("stck_bsop_date") or "").strip() < date_str
                            and safe_float(r.get("stck_clpr")) > 0.0
                        ],
                        key=lambda x: x[0],
                        reverse=True,
                    )
                    if len(prior) >= 6 and prior[5][1] > 0.0:
                        cand.metadata["prev_5d_ret"] = (prior[0][1] / prior[5][1] - 1.0) * 100.0
                except Exception as exc:
                    logger.debug("prev_5d_ret fallback failed for %s: %s", sym, exc, exc_info=True)
            cand.metadata["is_prev_nxt_active"] = (
                bool(feat.is_prev_nxt_active)
                if (feat is not None and feat.is_prev_nxt_active is not None)
                else False
            )
            out.append(cand)
        return out

    async def scan_universe(
        self,
        as_of: datetime,
        max_candidates: int = 30,
        extra_symbols: set[str] | None = None,
    ) -> list[ScreenerCandidate]:
        if as_of.time() < time(8, 50):
            return await self._scan_nxt_premarket(as_of, max_candidates)
        if as_of.time() < time(9, 0):
            return await self._scan_preopen_expected_opens(as_of, extra_symbols)
        if int(max_candidates) > 30:
            return await self._scan_regular_top100_krx(as_of, max_candidates)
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
