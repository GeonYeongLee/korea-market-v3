"""Live HTS Condition Search (`HHKST03900400`) & Causal Snapshot Adapter (`v4/adapters/kis/kr_spot/condition_search.py`)."""
from __future__ import annotations

import logging
from datetime import datetime, time
from typing import Any, Dict, List, Optional, Set
from zoneinfo import ZoneInfo

from v4.adapters.common._symbol_filter import is_valid_krx_common_stock
from v4.adapters.kis.kr_spot._parsers import safe_float as _f
from v4.adapters.kis.kr_spot._parsers import safe_int as _i
from v4.adapters.kis.kr_spot.client import KisKrSpotClient
from v4.adapters.kis.kr_spot.venue import KisVenueResolver
from v4.adapters.kis.transport import KisRateLimiter, compute_condition_poll_min_cycle_sec
from v4.core.models import ConditionCandidate, IntradaySnapshot, MinuteBar
from v4.core.ports import IConditionSearchPort

logger = logging.getLogger("korea_market.v4.adapters.kis.kr_spot.condition_search")
KST = ZoneInfo("Asia/Seoul")


def _ensure_kst(dt: datetime) -> datetime:
    return dt.replace(tzinfo=KST) if dt.tzinfo is None else dt.astimezone(KST)


class KisKrSpotConditionSearchAdapter(IConditionSearchPort):
    """Live KIS async implementation of `IConditionSearchPort`."""

    def __init__(
        self,
        client: KisKrSpotClient,
        nxt_symbols: Optional[Set[str]] = None,
        nxt_file: Optional[str] = "data/metadata/nxt_symbols.json",
        market_open_time: time = time(9, 0),
        rate_limiter: Optional[KisRateLimiter] = None,
        venue: Optional[KisVenueResolver] = None,
    ) -> None:
        self.client = client
        self.venue = venue or getattr(client, "venue", None) or KisVenueResolver.from_config(None, nxt_symbols, nxt_file)
        self.market_open_time = market_open_time
        self.limiter: KisRateLimiter = rate_limiter or client.rest.limiter
        self._rest_calls: int = 0
        self._last_dropped_log_key: Dict[str, tuple] = {}

    @property
    def rest_call_count(self) -> int:
        return self._rest_calls

    def compute_min_cycle_sec(self, calls_in_cycle: int = 1) -> float:
        return compute_condition_poll_min_cycle_sec(self.limiter.rate, calls_in_cycle=calls_in_cycle)

    def set_market_open_time(self, market_open_time: time) -> None:
        self.market_open_time = market_open_time

    async def poll_candidates(self, as_of: datetime, seq: str = "0") -> List[ConditionCandidate]:
        as_of_kst = _ensure_kst(as_of)
        try:
            self._rest_calls += 1
            raw_rows = await self.client.get_condition_search_result(seq)
        except Exception as exc:
            logger.warning("poll_candidates(seq=%s) failed: %s", seq, exc)
            return []

        candidates: List[ConditionCandidate] = []
        dropped: List[str] = []
        for row in raw_rows or []:
            sym = str(row.get("code") or row.get("stck_shrn_iscd") or "").strip()
            name = str(row.get("name") or row.get("hts_kor_isnm") or "").strip()
            if not is_valid_krx_common_stock(sym, name):
                dropped.append(sym or "<empty>")
                continue
            nxt_flag = self.venue.is_nxt_or_none(sym)
            candidates.append(
                ConditionCandidate(
                    symbol=sym, name=name, day_open=_f(row.get("open")), regular_day_low=_f(row.get("low")),
                    regular_cum_turnover=_f(row.get("trade_amt")) * 1000.0, current_price=_f(row.get("price")),
                    seq=str(seq), as_of=as_of_kst,
                    chgrate=_f(row.get("chgrate")), cttr=_f(row.get("cttr")),
                    venue_metadata={"is_nxt_eligible": nxt_flag} if nxt_flag is not None else {},
                )
            )
        if dropped:
            key = (as_of_kst.strftime("%Y%m%d%H%M"), str(seq), tuple(dropped))
            if self._last_dropped_log_key.get(str(seq)) != key:
                self._last_dropped_log_key[str(seq)] = key
                logger.info("poll_candidates(seq=%s) filtered %d symbols", seq, len(dropped))
        return candidates

    async def get_intraday_snapshot(self, symbol: str, as_of: datetime) -> Optional[IntradaySnapshot]:
        as_of_kst = _ensure_kst(as_of)
        is_nxt = self.venue.is_nxt_or_none(symbol)
        un_out: Dict[str, Any] = {}
        j_out: Dict[str, Any] = {}

        if is_nxt is not False:
            try:
                self._rest_calls += 1
                un_out = await self.client.get_current_price(symbol, "UN") or {}
            except Exception as exc:
                logger.warning("get_current_price(%s, UN) failed: %s", symbol, exc)

        try:
            self._rest_calls += 1
            j_out = await self.client.get_current_price(symbol, "J") or {}
        except Exception as exc:
            logger.warning("get_current_price(%s, J) failed: %s", symbol, exc)

        if not un_out and not j_out:
            return None

        un_vol, j_vol = _i(un_out.get("acml_vol")), _i(j_out.get("acml_vol"))
        resolved_nxt = is_nxt if is_nxt is not None else (un_vol > j_vol and un_vol > 0)
        turn_src = un_out if (resolved_nxt and _f(un_out.get("acml_tr_pbmn")) > 0.0) else (j_out or un_out)

        day_open, day_low, day_high = _f(j_out.get("stck_oprc")), _f(j_out.get("stck_lwpr")), _f(j_out.get("stck_hgpr"))
        cur_price = _f(turn_src.get("stck_prpr")) or _f(j_out.get("stck_prpr"))

        if day_open <= 0.0 or day_low <= 0.0:
            reg_bars = await self.get_recent_minute_bars(symbol, as_of_kst, limit=60)
            if reg_bars:
                day_open = day_open if day_open > 0.0 else reg_bars[0].open
                if day_low <= 0.0:
                    lows = [b.low for b in reg_bars if b.low > 0.0]
                    day_low = min(lows) if lows else day_low
                if day_high <= 0.0:
                    highs = [b.high for b in reg_bars if b.high > 0.0]
                    day_high = max(highs) if highs else day_high

        return IntradaySnapshot(
            symbol=symbol, as_of=as_of_kst, day_open=day_open, day_low=day_low, day_high=day_high,
            current_price=cur_price, cum_turnover=_f(turn_src.get("acml_tr_pbmn")),
            cum_volume=_i(turn_src.get("acml_vol")),
            venue_metadata={"is_nxt_eligible": bool(resolved_nxt)},
            source="UN+J" if resolved_nxt else "J",
            prev_close=(
                _f(j_out.get("stck_sdpr")) or _f(j_out.get("stck_prdy_clpr"))
                or _f(un_out.get("stck_sdpr")) or _f(un_out.get("stck_prdy_clpr"))
            ),
        )

    def _parse_regular_minute_bars(self, symbol: str, raw_bars: List[Dict[str, Any]], as_of: datetime) -> List[MinuteBar]:
        as_of_time = as_of.time()
        parsed: List[MinuteBar] = []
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
            parsed.append(
                MinuteBar(
                    symbol=symbol, dt=as_of.replace(hour=b_time.hour, minute=b_time.minute, second=0, microsecond=0),
                    open=open_p, high=high_p, low=low_p, close=close_p, volume=vol,
                    turnover=float(vol) * close_p, vwap=close_p, cum_turnover=_f(row.get("acml_tr_pbmn")),
                    is_premarket=False, source="kis_rest",
                )
            )
        return parsed

    async def get_recent_minute_bars(self, symbol: str, as_of: datetime, limit: int = 30) -> List[MinuteBar]:
        as_of_kst = _ensure_kst(as_of)
        to_hour = as_of_kst.strftime("%H%M%S")
        parsed: List[MinuteBar] = []
        for m_div in self.venue.minute_bar_divs(symbol):
            try:
                self._rest_calls += 1
                raw_bars = await self.client.get_today_minute_bars(symbol, to_hour, m_div, allow_fallback=False)
            except Exception as exc:
                logger.warning("get_today_minute_bars(%s, %s) failed: %s", symbol, m_div, exc)
                continue
            if raw_bars:
                parsed = self._parse_regular_minute_bars(symbol, raw_bars, as_of_kst)
                if parsed:
                    break
        if not parsed:
            return []
        parsed.sort(key=lambda b: b.dt)
        for idx in range(1, len(parsed)):
            diff_to = parsed[idx].cum_turnover - parsed[idx - 1].cum_turnover
            if diff_to > 0.0:
                parsed[idx].turnover = diff_to
        return parsed[-limit:] if limit > 0 else parsed


KisConditionSearchAdapter = KisKrSpotConditionSearchAdapter
