"""
Live HTS Condition Search (`HHKST03900400`) & Causal Snapshot Adapter for Korea Market v4.
Implements `IConditionSearchPort` with dynamic KIS API TPS rate limiting and KRX/NXT
regular-session `day_open`/`day_low`/`day_high` isolation from 08:00~08:50 premarket.
"""

from __future__ import annotations

import asyncio
import logging
from datetime import datetime, time
from typing import Any

from core.krx_symbols import DEFAULT_NXT_SYMBOLS_PATH
from core.rate_limiter import RateLimiter, compute_condition_poll_min_cycle_sec, get_rate_limiter
from core.rest_client import KISRestClient
from v4.adapters._symbol_filter import is_valid_krx_common_stock
from v4.adapters.kis._parsers import safe_float as _f, safe_int as _i
from v4.adapters.kis.venue import KisVenueResolver
from v4.interfaces import IConditionSearchPort
from v4.models import ConditionCandidate, IntradaySnapshot, MinuteBar

logger = logging.getLogger("korea_market.v4.adapters.kis.condition_search")


class KisConditionSearchAdapter(IConditionSearchPort):
    """Live KIS REST implementation of `IConditionSearchPort`."""

    def __init__(
        self,
        client: KISRestClient | None = None,
        nxt_symbols: set[str] | None = None,
        nxt_file: str | None = DEFAULT_NXT_SYMBOLS_PATH,
        market_open_time: time = time(9, 0),
        rate_limiter: RateLimiter | None = None,
        venue: KisVenueResolver | None = None,
    ) -> None:
        self.client = client or KISRestClient()
        self.venue = KisVenueResolver.from_config(venue, nxt_symbols, nxt_file)
        self.market_open_time = market_open_time
        client_limiter = getattr(self.client, "limiter", None)
        if rate_limiter is not None:
            self.limiter = rate_limiter
        elif isinstance(client_limiter, RateLimiter):
            self.limiter = client_limiter
        else:
            self.limiter = get_rate_limiter(
                getattr(getattr(self.client, "cfg", None), "env", "real")
            )
        self.rest_call_count: int = 0
        self._last_dropped_log_key: dict[str, tuple] = {}

    def compute_min_cycle_sec(self, calls_in_cycle: int = 1) -> float:
        """Computes minimum condition-poll cycle seconds from active KIS API TPS."""
        return compute_condition_poll_min_cycle_sec(
            self.limiter.rate, calls_in_cycle=calls_in_cycle
        )

    def set_market_open_time(self, market_open_time: time) -> None:
        """Updates regular-session open time (e.g., 10:00 on CSAT/New Year days)."""
        self.market_open_time = market_open_time

    def _is_nxt(self, symbol: str) -> bool | None:
        return self.venue.is_nxt_or_none(symbol)

    async def _acquire_if_unshared(self) -> None:
        """Acquires limiter only when not already shared with `self.client.limiter` (avoids 2x token burn)."""
        if self.limiter is not getattr(self.client, "limiter", None):
            await self.limiter.acquire_async()

    async def poll_candidates(self, as_of: datetime, seq: str = "0") -> list[ConditionCandidate]:
        """Polls `HHKST03900400` (`seq="0"` or `"1"`) via shared rate limiter; returns `[]` on failure."""
        try:
            await self._acquire_if_unshared()
            self.rest_call_count += 1
            rows = await asyncio.to_thread(self.client.get_condition_search_result, seq)
        except Exception as exc:
            logger.warning("poll_candidates(seq=%s) failed: %s", seq, exc, exc_info=True)
            return []
        candidates: list[ConditionCandidate] = []
        dropped_codes: list[str] = []
        raw_rows = rows or []
        for row in raw_rows:
            sym = str(row.get("code") or row.get("stck_shrn_iscd") or "").strip()
            name = str(row.get("name") or row.get("hts_kor_isnm") or "").strip()
            if not is_valid_krx_common_stock(sym, name):
                dropped_codes.append(sym or "<empty>")
                continue
            candidates.append(
                ConditionCandidate(
                    symbol=sym,
                    name=name,
                    day_open=_f(row.get("open")),
                    krx_day_low=_f(row.get("low")),
                    krx_cum_turnover=_f(row.get("trade_amt")) * 1000.0,
                    current_price=_f(row.get("price")),
                    is_nxt_eligible=self._is_nxt(sym),
                    seq=str(seq),
                    as_of=as_of,
                    chgrate=_f(row.get("chgrate")),
                    cttr=_f(row.get("cttr")),
                )
            )
        if dropped_codes:
            seq_key = str(seq)
            dedup_key = (as_of.strftime("%Y%m%d%H%M"), seq_key, tuple(dropped_codes))
            if self._last_dropped_log_key.get(seq_key) != dedup_key:
                self._last_dropped_log_key[seq_key] = dedup_key
                logger.info(
                    "poll_candidates(seq=%s) filtered non-6digit symbols: raw_count=%d kept=%d dropped=%s",
                    seq_key,
                    len(raw_rows),
                    len(candidates),
                    dropped_codes[:10],
                )
        return candidates

    async def get_intraday_snapshot(self, symbol: str, as_of: datetime) -> IntradaySnapshot | None:
        """
        Fetches causal snapshot as of `as_of`:
        - For NXT-eligible: `cum_turnover`/`cum_volume` from `"UN"`,
          `day_open`/`day_low`/`day_high` strictly from `"J"` (08:00~08:50 isolation).
        - For non-NXT: `"J"` only.
        """
        is_nxt = self._is_nxt(symbol)
        un_out: dict[str, Any] = {}
        j_out: dict[str, Any] = {}

        if is_nxt is not False:
            try:
                await self._acquire_if_unshared()
                self.rest_call_count += 1
                un_out = await asyncio.to_thread(self.client.get_current_price, symbol, "UN") or {}
            except Exception as exc:
                logger.warning("get_current_price(%s, UN) failed: %s", symbol, exc, exc_info=True)

        try:
            await self._acquire_if_unshared()
            self.rest_call_count += 1
            j_out = await asyncio.to_thread(self.client.get_current_price, symbol, "J") or {}
        except Exception as exc:
            logger.warning("get_current_price(%s, J) failed: %s", symbol, exc, exc_info=True)

        if not un_out and not j_out:
            return None

        un_vol = _i(un_out.get("acml_vol"))
        j_vol = _i(j_out.get("acml_vol"))
        resolved_nxt = is_nxt if is_nxt is not None else (un_vol > j_vol and un_vol > 0)

        turn_src = un_out if (resolved_nxt and _f(un_out.get("acml_tr_pbmn")) > 0.0) else j_out
        if not turn_src:
            turn_src = un_out or j_out

        # Strictly isolate day_open / day_low / day_high from KRX ("J") or regular bars
        day_open = _f(j_out.get("stck_oprc"))
        day_low = _f(j_out.get("stck_lwpr"))
        day_high = _f(j_out.get("stck_hgpr"))
        cur_price = _f(turn_src.get("stck_prpr")) or _f(j_out.get("stck_prpr"))

        if day_open <= 0.0 or day_low <= 0.0:
            reg_bars = await self.get_recent_minute_bars(symbol, as_of, limit=60)
            if reg_bars:
                if day_open <= 0.0:
                    day_open = reg_bars[0].open
                if day_low <= 0.0:
                    lows = [b.low for b in reg_bars if b.low > 0.0]
                    day_low = min(lows) if lows else day_low
                if day_high <= 0.0:
                    highs = [b.high for b in reg_bars if b.high > 0.0]
                    day_high = max(highs) if highs else day_high

        return IntradaySnapshot(
            symbol=symbol,
            as_of=as_of,
            day_open=day_open,
            day_low=day_low,
            day_high=day_high,
            current_price=cur_price,
            cum_turnover=_f(turn_src.get("acml_tr_pbmn")),
            cum_volume=_i(turn_src.get("acml_vol")),
            is_nxt_eligible=bool(resolved_nxt),
            source="UN+J" if resolved_nxt else "J",
            prev_close=(
                _f(j_out.get("stck_sdpr"))
                or _f(j_out.get("stck_prdy_clpr"))
                or _f(un_out.get("stck_sdpr"))
                or _f(un_out.get("stck_prdy_clpr"))
            ),
        )

    async def get_krx_open_price(self, symbol: str, as_of: datetime) -> float | None:
        """
        Returns the KRX regular-session open (`FHKST01010100` `"J"` `stck_oprc`).

        Exists for NXT (`H0UNCNT0`) symbols whose ticks carry no
        `krx_day_open`: the authoritative KRX open comes from the `"J"`
        quote, never from a tick price or the `"UN"` premarket fields.
        Confirmation predicate: `stck_oprc > 0 AND acml_vol > 0 AND
        stck_prpr > 0`. A positive `stck_oprc` with `acml_vol == 0` is a
        pre-trade/residual snapshot (previous close or untraded placeholder),
        never a confirmed open. Returns None on failure / unconfirmed quote
        so the caller retries on a later pulse (the overnight fail-safe still
        fires at hold expiry). Never propagates exceptions.
        """
        if as_of.time() < self.market_open_time:
            return None
        try:
            await self._acquire_if_unshared()
            self.rest_call_count += 1
            j_out = await asyncio.to_thread(self.client.get_current_price, symbol, "J") or {}
        except Exception as exc:
            logger.warning("get_krx_open_price(%s, J) failed: %s", symbol, exc, exc_info=True)
            return None
        if _f(j_out.get("stck_prpr")) <= 0.0 or _i(j_out.get("acml_vol")) <= 0:
            return None
        open_px = _f(j_out.get("stck_oprc"))
        return open_px if open_px > 0.0 else None

    def _parse_regular_minute_bars(
        self, symbol: str, raw_bars: list[dict[str, Any]], as_of: datetime
    ) -> list[MinuteBar]:
        """Parses raw KIS minute rows into regular-session (>= market_open_time, volume > 0) MinuteBars."""
        as_of_time = as_of.time()
        parsed: list[MinuteBar] = []
        for row in raw_bars:
            hhmmss = str(row.get("stck_cntg_hour") or "").strip().zfill(6)
            if len(hhmmss) < 6 or not hhmmss.isdigit():
                continue
            try:
                b_time = time(int(hhmmss[:2]), int(hhmmss[2:4]), 0)
            except ValueError:
                continue
            if b_time < self.market_open_time or b_time > as_of_time:
                continue

            vol = _i(row.get("cntg_vol"))
            if vol <= 0:
                continue

            close_p = _f(row.get("stck_prpr"))
            open_p = _f(row.get("stck_oprc")) or close_p
            high_p = _f(row.get("stck_hgpr")) or max(open_p, close_p)
            low_p = _f(row.get("stck_lwpr")) or min(open_p, close_p)
            cum_to = _f(row.get("acml_tr_pbmn"))
            b_dt = as_of.replace(hour=b_time.hour, minute=b_time.minute, second=0, microsecond=0)

            parsed.append(
                MinuteBar(
                    symbol=symbol,
                    dt=b_dt,
                    open=open_p,
                    high=high_p,
                    low=low_p,
                    close=close_p,
                    volume=vol,
                    turnover=float(vol) * close_p,
                    vwap=close_p,
                    cum_turnover=cum_to,
                    is_premarket=False,
                    source="kis_rest",
                )
            )
        return parsed

    async def get_recent_minute_bars(
        self, symbol: str, as_of: datetime, limit: int = 30
    ) -> list[MinuteBar]:
        """Fetches regular-session (>= market_open_time, volume > 0) 1m bars up to `as_of`."""
        to_hour = as_of.strftime("%H%M%S")
        fn = self.client.get_today_minute_bars
        # Disable internal fallback on real KISRestClient so ordered divs never double-loop (e.g. UN->J then J->UN).
        disable_inner_fallback = (
            getattr(fn, "__func__", None) is KISRestClient.get_today_minute_bars
        )
        parsed: list[MinuteBar] = []
        for m_div in self.venue.minute_bar_divs(symbol):
            try:
                await self._acquire_if_unshared()
                self.rest_call_count += 1
                if disable_inner_fallback:
                    raw_bars = await asyncio.to_thread(fn, symbol, to_hour, m_div, False)
                else:
                    raw_bars = await asyncio.to_thread(fn, symbol, to_hour, m_div)
            except Exception as exc:
                logger.warning(
                    "get_today_minute_bars(%s, %s) failed: %s", symbol, m_div, exc, exc_info=True
                )
                continue
            if not raw_bars:
                continue
            parsed = self._parse_regular_minute_bars(symbol, raw_bars, as_of)
            if parsed:
                break
        if not parsed:
            return []

        parsed.sort(key=lambda b: b.dt)
        if len(parsed) > 1:
            for idx in range(1, len(parsed)):
                diff_to = parsed[idx].cum_turnover - parsed[idx - 1].cum_turnover
                if diff_to > 0.0:
                    parsed[idx].turnover = diff_to

        return parsed[-limit:] if limit > 0 else parsed
