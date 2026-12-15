"""
Korea Investment & Securities (KIS) REST API Client
Provides domestic stock ranking, minute quotes, account balance, and order execution.
"""

from __future__ import annotations

import logging
import random
import time
from datetime import datetime, timedelta, timezone
from typing import Any

import requests
from requests.adapters import HTTPAdapter

from config.settings import Settings, settings
from core.auth import TokenManager
from core.krx_symbols import get_nxt_symbols
from core.krx_ticks import round_to_krx_tick
from core.rate_limiter import RateLimiter, get_rate_limiter
from core.telemetry import telemetry

logger = logging.getLogger("kis.rest")
_KST = timezone(timedelta(hours=9))


class KISRestClient:
    """REST Client for KIS Developers Open API (VTS & REAL)."""

    def __init__(
        self,
        cfg: Settings | None = None,
        token_mgr: TokenManager | None = None,
        limiter: RateLimiter | None = None,
    ) -> None:
        self.cfg = cfg or settings
        self.token_mgr = token_mgr or TokenManager(self.cfg)
        # Automatically select 1.8 TPS for VTS or 12.0 TPS for REAL
        self.limiter = limiter or get_rate_limiter(self.cfg.env)

        # High-performance persistent connection pooling (reduces REST latency by ~150ms per call)
        self.session = requests.Session()
        adapter = HTTPAdapter(pool_connections=15, pool_maxsize=20, max_retries=1)
        self.session.mount("https://", adapter)
        self.session.mount("http://", adapter)
        self._order_exchanges: dict[str, str] = {}
        self._last_psearch_warn_ts: dict[str, float] = {}

    @property
    def base_url(self) -> str:
        return self.cfg.endpoints.rest_url

    def _get_headers(self, tr_id: str, hashkey: str | None = None) -> dict[str, str]:
        token = self.token_mgr.get_access_token()
        headers = {
            "content-type": "application/json; charset=utf-8",
            "authorization": f"Bearer {token}",
            "appkey": self.cfg.app_key,
            "appsecret": self.cfg.app_secret,
            "tr_id": tr_id,
            "custtype": "P",
        }
        if hashkey:
            headers["hashkey"] = hashkey
        return headers

    def _send_request(
        self,
        method: str,
        url: str,
        headers: dict[str, str] | None = None,
        params: dict[str, Any] | None = None,
        json: dict[str, Any] | None = None,
        timeout: int = 10,
    ) -> requests.Response:
        t0 = time.perf_counter()
        resp = None
        status_code = 0
        rt_cd = ""
        msg_cd = ""
        msg1 = ""
        backoffs = [0.2, 0.5]
        max_attempts = 3
        try:
            for attempt in range(1, max_attempts + 1):
                if attempt > 1:
                    self.limiter.acquire_sync()
                if method.upper() == "POST":
                    resp = self.session.post(url, headers=headers, json=json, timeout=timeout)
                else:
                    resp = self.session.get(url, headers=headers, params=params, timeout=timeout)
                status_code = getattr(resp, "status_code", 0)
                rt_cd, msg_cd, msg1 = "", "", ""
                try:
                    data = resp.json() if hasattr(resp, "json") else {}
                    if isinstance(data, dict):
                        rt_cd = str(data.get("rt_cd", ""))
                        msg_cd = str(data.get("msg_cd", ""))
                        msg1 = str(data.get("msg1", ""))
                except Exception:
                    logger.debug(
                        "Failed to parse KIS response JSON for telemetry fields", exc_info=True
                    )
                    rt_cd, msg_cd, msg1 = "", "", ""

                # Explicitly classify KIS rate-limit rejections (HTTP 429 / EGW00201) as retryable
                is_rate_limited = (
                    status_code == 429 or msg_cd == "EGW00201" or "초당 거래건수를 초과" in msg1
                )

                if is_rate_limited and attempt < max_attempts:
                    delay = 0.35 * (2 ** (attempt - 1)) + random.uniform(0.05, 0.20)
                    logger.warning(
                        f"KIS rate limit hit (HTTP {status_code}, msg_cd={msg_cd}, msg1={msg1}) "
                        f"on {method} {url} (attempt {attempt}/{max_attempts}). Retrying in {delay:.2f}s..."
                    )
                    time.sleep(delay)
                    continue

                # Do not retry deterministic KIS API business rejections (e.g., HTTP 500 with rt_cd='1' & msg1)
                is_business_error = rt_cd == "1" and bool(msg1) and not is_rate_limited

                # Transient 5xx retry defense
                if (
                    status_code in (500, 502, 503, 504)
                    and not is_business_error
                    and attempt < max_attempts
                ):
                    delay = backoffs[attempt - 1] if (attempt - 1) < len(backoffs) else 0.5
                    logger.warning(
                        f"Transient HTTP {status_code} on {method} {url} (attempt {attempt}/{max_attempts}). "
                        f"Retrying in {delay:.1f}s..."
                    )
                    time.sleep(delay)
                    continue
                break

            return resp
        finally:
            latency_ms = (time.perf_counter() - t0) * 1000.0
            endpoint = url.replace(self.base_url, "") if self.base_url in url else url
            telemetry.record_api_call(
                endpoint=endpoint,
                method=method,
                params=params,
                body=json,
                status_code=status_code,
                rt_cd=rt_cd,
                msg1=msg1,
                latency_ms=latency_ms,
                extra={"msg_cd": msg_cd} if msg_cd else None,
            )

    # =========================================================================
    # 1. Market Data APIs
    # =========================================================================

    def _fetch_volume_rank_single(
        self,
        market_div: str,
        market: str = "0000",
        rank_sort: str = "3",
        exclude_target: str = "0000001000",  # 9번째 비트 0: 신용주문불가(증거금 100%) 종목 허용
    ) -> list[dict[str, Any]]:
        """단일 시장(KRX: 'J', NXT: 'NX') 거래량/거래대금 순위 조회."""
        self.limiter.acquire_sync()
        url = f"{self.base_url}/uapi/domestic-stock/v1/quotations/volume-rank"
        tr_id = "FHPST01710000"
        headers = self._get_headers(tr_id)
        params = {
            "FID_COND_MRKT_DIV_CODE": market_div,
            "FID_COND_SCR_DIV_CODE": "20171",
            "FID_INPUT_ISCD": market,  # 0000: 전체, 0001: 코스피, 1001: 코스닥
            "FID_DIV_CLS_CODE": "0",  # 0: 전체
            "FID_BLNG_CLS_CODE": rank_sort,  # 3: 거래대금순
            "FID_TRGT_CLS_CODE": "111111111",  # 증거금률 100% 포함 등 전체
            "FID_TRGT_EXLS_CLS_CODE": exclude_target,  # ETF/ETN만 제외 (우선주/스팩/위험종목 등 다른 필터 모두 해제)
            "FID_INPUT_PRICE_1": "",
            "FID_INPUT_PRICE_2": "",
            "FID_VOL_CNT": "",
            "FID_INPUT_DATE_1": "",
        }

        resp = self._send_request("GET", url, headers=headers, params=params, timeout=10)
        resp.raise_for_status()
        data = resp.json()

        if data.get("rt_cd") != "0":
            logger.warning(
                f"get_volume_rank({market_div}) returned code {data.get('rt_cd')}: {data.get('msg1')}"
            )
            return []

        return data.get("output") or []

    def get_volume_rank(
        self,
        market: str = "0000",
        rank_sort: str = "3",  # '3': 거래대금순, '0': 거래량순
        market_div: str = "UN",  # 'UN': KRX+NXT 통합, 'J': KRX 단독, 'NX': NXT 단독
        exclude_target: str = "0000001000",  # 9번째 비트 0: 신용주문불가(증거금 100%) 종목 허용
    ) -> list[dict[str, Any]]:
        """
        주식 거래대금/거래량 순위 조회 (TR: FHPST01710000).
        09:00 개장 직후 수급이 가장 많이 몰리는 종목들을 추출하는 핵심 API입니다.
        market_div='UN'인 경우 KRX('J')와 NXT('NX')를 각각 조회하여 거래대금을 통합 합산/정렬합니다.
        """
        if market_div in ("J", "NX", "W"):
            return self._fetch_volume_rank_single(
                market_div=market_div,
                market=market,
                rank_sort=rank_sort,
                exclude_target=exclude_target,
            )

        # UN (KRX + NXT 통합 모드)
        krx_items = self._fetch_volume_rank_single(
            market_div="J",
            market=market,
            rank_sort=rank_sort,
            exclude_target=exclude_target,
        )
        nxt_items = self._fetch_volume_rank_single(
            market_div="NX",
            market=market,
            rank_sort=rank_sort,
            exclude_target=exclude_target,
        )

        merged: dict[str, dict[str, Any]] = {}

        for it in krx_items:
            code = it.get("mksc_shrn_iscd") or it.get("stck_shrn_iscd")
            if not code:
                continue
            to = float(it.get("acml_tr_pbmn") or 0.0)
            vol = int(it.get("acml_vol") or 0)
            item_copy = dict(it)
            item_copy["_krx_to"] = to
            item_copy["_nxt_to"] = 0.0
            item_copy["_tot_to"] = to
            item_copy["acml_tr_pbmn"] = str(int(to))
            item_copy["acml_vol"] = str(vol)
            merged[code] = item_copy

        for it in nxt_items:
            code = it.get("mksc_shrn_iscd") or it.get("stck_shrn_iscd")
            if not code:
                continue
            to = float(it.get("acml_tr_pbmn") or 0.0)
            vol = int(it.get("acml_vol") or 0)
            if code in merged:
                merged[code]["_nxt_to"] = to
                merged[code]["_tot_to"] += to
                merged[code]["acml_tr_pbmn"] = str(int(merged[code]["_tot_to"]))
                merged[code]["acml_vol"] = str(int(merged[code]["acml_vol"]) + vol)
            else:
                item_copy = dict(it)
                item_copy["_krx_to"] = 0.0
                item_copy["_nxt_to"] = to
                item_copy["_tot_to"] = to
                item_copy["acml_tr_pbmn"] = str(int(to))
                item_copy["acml_vol"] = str(vol)
                merged[code] = item_copy

        # Sort by total turnover descending
        sorted_list = sorted(merged.values(), key=lambda x: x.get("_tot_to", 0.0), reverse=True)
        for idx, item in enumerate(sorted_list, 1):
            item["data_rank"] = str(idx)

        return sorted_list

    def _fetch_fluctuation_rank_single(
        self,
        market_div: str,
        market: str = "0000",
        rank_sort: str = "2",
        exclude_target: str = "0000001000",
        min_rate: str = "",
        max_rate: str = "",
    ) -> list[dict[str, Any]]:
        self.limiter.acquire_sync()
        url = f"{self.base_url}/uapi/domestic-stock/v1/ranking/fluctuation"
        tr_id = "FHPST01700000"
        headers = self._get_headers(tr_id)
        params = {
            "FID_COND_MRKT_DIV_CODE": market_div,
            "FID_COND_SCR_DIV_CODE": "20170",
            "FID_INPUT_ISCD": market,
            "FID_RANK_SORT_CLS_CODE": rank_sort,
            "FID_INPUT_CNT_1": "0",
            "FID_PRC_CLS_CODE": "0",
            "FID_INPUT_PRICE_1": "",
            "FID_INPUT_PRICE_2": "",
            "FID_VOL_CNT": "",
            "FID_TRGT_CLS_CODE": "0",
            "FID_TRGT_EXLS_CLS_CODE": exclude_target,
            "FID_DIV_CLS_CODE": "0",
            "FID_RSFL_RATE1": min_rate,
            "FID_RSFL_RATE2": max_rate,
        }
        resp = self._send_request("GET", url, headers=headers, params=params, timeout=10)
        resp.raise_for_status()
        data = resp.json()
        if data.get("rt_cd") != "0":
            logger.warning(
                f"get_fluctuation_rank({market_div}) returned code {data.get('rt_cd')}: {data.get('msg1')}"
            )
            return []
        return data.get("output") or []

    def get_fluctuation_rank(
        self,
        market: str = "0000",
        market_div: str = "UN",  # 'UN': KRX+NXT 통합 모드 (기본값)
        rank_sort: str = "2",  # '2': 시가대비상승율순, '0': 전일대비상승율순
        exclude_target: str = "0000001000",  # 9번째 비트 0: 신용주문불가(증거금 100%) 종목 허용
        min_rate: str = "",
        max_rate: str = "",
    ) -> list[dict[str, Any]]:
        """
        국내주식 등락율 순위 조회 (TR: FHPST01700000).
        market_div='UN'인 경우 KRX('J')와 NXT('NX') 양쪽의 시가대비 상승율 리더를
        각각 조회하여 중복 없이 통합 풀로 병합 반환합니다.
        """
        if market_div in ("J", "NX", "W"):
            return self._fetch_fluctuation_rank_single(
                market_div=market_div,
                market=market,
                rank_sort=rank_sort,
                exclude_target=exclude_target,
                min_rate=min_rate,
                max_rate=max_rate,
            )

        # UN (KRX + NXT 통합 병합)
        krx_items = self._fetch_fluctuation_rank_single(
            market_div="J",
            market=market,
            rank_sort=rank_sort,
            exclude_target=exclude_target,
            min_rate=min_rate,
            max_rate=max_rate,
        )
        nxt_items = self._fetch_fluctuation_rank_single(
            market_div="NX",
            market=market,
            rank_sort=rank_sort,
            exclude_target=exclude_target,
            min_rate=min_rate,
            max_rate=max_rate,
        )

        merged: dict[str, dict[str, Any]] = {}
        for it in krx_items:
            code = it.get("stck_shrn_iscd")
            if code:
                it_copy = dict(it)
                it_copy["_market_src"] = "KRX"
                merged[code] = it_copy

        for it in nxt_items:
            code = it.get("stck_shrn_iscd")
            if not code:
                continue
            if code not in merged:
                it_copy = dict(it)
                it_copy["_market_src"] = "NXT"
                merged[code] = it_copy
            else:
                merged[code]["_market_src"] = "BOTH"
                nxt_rate = float(it.get("oprc_vrss_prpr_rate", 0.0) or 0.0)
                krx_rate = float(merged[code].get("oprc_vrss_prpr_rate", 0.0) or 0.0)
                if nxt_rate > krx_rate:
                    merged[code]["oprc_vrss_prpr_rate"] = str(nxt_rate)

        def _get_rate(x: dict[str, Any]) -> float:
            try:
                return float(x.get("oprc_vrss_prpr_rate", 0.0) or 0.0)
            except (TypeError, ValueError):
                return 0.0

        sorted_list = sorted(merged.values(), key=_get_rate, reverse=True)
        for idx, item in enumerate(sorted_list, 1):
            item["data_rank"] = str(idx)
        return sorted_list

    def get_current_price(self, symbol: str, market_div: str = "UN") -> dict[str, Any]:
        """주식 현재가 시세 조회 (TR: FHKST01010100). market_div='UN'으로 통합 시세 조회."""
        self.limiter.acquire_sync()
        url = f"{self.base_url}/uapi/domestic-stock/v1/quotations/inquire-price"
        tr_id = "FHKST01010100"
        headers = self._get_headers(tr_id)
        params = {
            "FID_COND_MRKT_DIV_CODE": market_div,
            "FID_INPUT_ISCD": symbol,
        }
        resp = self._send_request("GET", url, headers=headers, params=params, timeout=5)
        resp.raise_for_status()
        data = resp.json()
        return data.get("output") or {}

    def get_orderbook(self, symbol: str, market_div: str = "J") -> dict[str, Any]:
        """주식호가 조회 (TR: FHKST01010200) — 주문 제출 직전 호가 잔량 스냅샷용."""
        self.limiter.acquire_sync()
        url = f"{self.base_url}/uapi/domestic-stock/v1/quotations/inquire-asking-price-exp-ccn"
        tr_id = "FHKST01010200"
        headers = self._get_headers(tr_id)
        params = {
            "FID_COND_MRKT_DIV_CODE": market_div,
            "FID_INPUT_ISCD": symbol,
        }
        resp = self._send_request("GET", url, headers=headers, params=params, timeout=5)
        resp.raise_for_status()
        data = resp.json()
        return data.get("output1") or {}

    def get_daily_bars(
        self, symbol: str, days: int = 90, market_div: str = "J"
    ) -> list[dict[str, Any]]:
        """주식 기간별 일봉 조회 (TR: FHKST03010100) — 60일 신고가 폴백 계산용."""
        from datetime import timedelta

        self.limiter.acquire_sync()
        end_dt = datetime.now(_KST)
        start_dt = end_dt - timedelta(days=max(30, int(days * 1.6)))
        url = f"{self.base_url}/uapi/domestic-stock/v1/quotations/inquire-daily-itemchartprice"
        tr_id = "FHKST03010100"
        headers = self._get_headers(tr_id)
        params = {
            "FID_COND_MRKT_DIV_CODE": market_div,
            "FID_INPUT_ISCD": symbol,
            "FID_INPUT_DATE_1": start_dt.strftime("%Y%m%d"),
            "FID_INPUT_DATE_2": end_dt.strftime("%Y%m%d"),
            "FID_PERIOD_DIV_CODE": "D",
            "FID_ORG_ADJ_PRC": "0",
        }
        resp = self._send_request("GET", url, headers=headers, params=params, timeout=5)
        resp.raise_for_status()
        data = resp.json()
        return data.get("output2") or []

    def get_today_minute_bars(
        self,
        symbol: str,
        to_hour: str | None = None,
        market_div: str = "J",  # 'J': KRX 정규장 분봉 우선 (UN 0거래량 더미·NXT 프리마켓 오염 방지)
        allow_fallback: bool = True,
    ) -> list[dict[str, Any]]:
        """
        주식 당일 분봉 조회 (TR: FHKST03010200).
        장중 실시간 주도주 발굴 시(구독 시점) 09:00부터 현재까지의 공인 1분봉 데이터를
        1회 즉시 동기화하여 진입 조건 및 기준봉 손절선을 완전체로 복원합니다.
        기본적으로 'J'(KRX 정규장)를 우선 조회하여 UN 더미봉(cntg_vol=0)을 방지하고,
        유효 거래량 봉이 전혀 없는 경우에만 대체 시장구분으로 폴백합니다.
        """
        url = f"{self.base_url}/uapi/domestic-stock/v1/quotations/inquire-time-itemchartprice"
        tr_id = "FHKST03010200"
        raw_hour = to_hour or datetime.now(_KST).strftime("%H%M%S")
        hour_str = min(raw_hour, "153000") if raw_hour > "153000" else raw_hour

        def _fetch_valid_bars(m_div: str) -> list[dict[str, Any]]:
            self.limiter.acquire_sync()
            headers = self._get_headers(tr_id)
            params = {
                "FID_COND_MRKT_DIV_CODE": m_div,
                "FID_INPUT_ISCD": symbol,
                "FID_INPUT_HOUR_1": hour_str,
                "FID_PW_DATA_INCU_YN": "N",
                "FID_ETC_CLS_CODE": "",
            }
            try:
                resp = self._send_request("GET", url, headers=headers, params=params, timeout=5)
                resp.raise_for_status()
                data = resp.json()
                if data.get("rt_cd") == "0":
                    raw_out = data.get("output2") or []
                    return [
                        b for b in raw_out if float(b.get("cntg_vol") or b.get("volume") or 0) > 0
                    ]
            except Exception as e:
                logger.warning(
                    f"get_today_minute_bars({symbol}, {m_div}) failed: {e}", exc_info=True
                )
            return []

        bars = _fetch_valid_bars(market_div)
        if not bars and allow_fallback:
            fallback_div = "J" if market_div != "J" else "UN"
            bars = _fetch_valid_bars(fallback_div)

        return bars

    # =========================================================================
    # 1b. HTS Condition Search APIs (종목조건검색)
    # =========================================================================

    def get_condition_search_title(self) -> list[dict[str, Any]]:
        """
        HTS 서버 저장 사용자 조건검색 목록 조회 (TR: HHKST03900300).
        등록된 조건식의 seq 및 condition_nm 목록을 반환합니다.
        """
        self.limiter.acquire_sync()
        url = f"{self.base_url}/uapi/domestic-stock/v1/quotations/psearch-title"
        tr_id = "HHKST03900300"
        headers = self._get_headers(tr_id)
        params = {"user_id": self.cfg.hts_id}
        resp = self._send_request("GET", url, headers=headers, params=params, timeout=10)
        resp.raise_for_status()
        data = resp.json()
        if data.get("rt_cd") != "0":
            logger.warning(
                f"get_condition_search_title returned {data.get('rt_cd')}: {data.get('msg1')}"
            )
            return []
        return data.get("output2") or data.get("output") or []

    def get_condition_search_result(self, seq: str = "0") -> list[dict[str, Any]]:
        """
        HTS 서버 저장 종목조건검색 결과 실시간 조회 (TR: HHKST03900400).
        지정된 조건식(seq)에 부합하는 종목 리스트(최대 100건)를 반환합니다.
        반환 필드: code(종목코드), name(종목명), price(현재가), open(시가),
                  high(고가), low(저가), chgrate(등락률), trade_amt(거래대금-천원단위), cttr(체결강도)
        """
        self.limiter.acquire_sync()
        url = f"{self.base_url}/uapi/domestic-stock/v1/quotations/psearch-result"
        tr_id = "HHKST03900400"
        headers = self._get_headers(tr_id)
        params = {
            "user_id": self.cfg.hts_id,
            "seq": str(seq),
        }
        resp = self._send_request("GET", url, headers=headers, params=params, timeout=10)
        status_code = getattr(resp, "status_code", 200)
        data: dict[str, Any] = {}
        try:
            parsed = resp.json() if hasattr(resp, "json") else {}
            if isinstance(parsed, dict):
                data = parsed
        except Exception:
            logger.debug(
                "get_condition_search_result: non-JSON response body (treated as empty)",
                exc_info=True,
            )
            data = {}

        rt_cd = str(data.get("rt_cd", "")) if data else ""
        msg_cd = str(data.get("msg_cd", "")) if data else ""
        msg1 = str(data.get("msg1", "")) if data else ""

        if rt_cd == "1" and msg_cd == "MCA05918":
            logger.debug(
                f"get_condition_search_result(seq={seq}) returned 0 matches "
                f"(HTTP {status_code} rt_cd={rt_cd} msg_cd={msg_cd}: {msg1})"
            )
            return []

        if rt_cd and rt_cd != "0":
            warn_key = f"{seq}:{status_code}:{rt_cd}:{msg_cd}:{msg1}"
            now_ts = time.monotonic()
            last_ts = self._last_psearch_warn_ts.get(warn_key)
            if last_ts is None or (now_ts - last_ts) >= 30.0:
                self._last_psearch_warn_ts[warn_key] = now_ts
                logger.warning(
                    f"get_condition_search_result(seq={seq}) returned HTTP {status_code} "
                    f"rt_cd={rt_cd} msg_cd={msg_cd}: {msg1}"
                )
            else:
                logger.debug(
                    f"get_condition_search_result(seq={seq}) returned HTTP {status_code} "
                    f"rt_cd={rt_cd} msg_cd={msg_cd}: {msg1}"
                )
            return []

        if isinstance(status_code, int) and (status_code >= 500 or status_code == 429):
            warn_key = f"{seq}:http_{status_code}"
            now_ts = time.monotonic()
            last_ts = self._last_psearch_warn_ts.get(warn_key)
            if last_ts is None or (now_ts - last_ts) >= 30.0:
                self._last_psearch_warn_ts[warn_key] = now_ts
                body_preview = msg1 or str(getattr(resp, "text", "") or "")[:200]
                logger.warning(
                    f"get_condition_search_result(seq={seq}) failed with HTTP {status_code}: {body_preview}"
                )
            return []

        if not data:
            resp.raise_for_status()
            return []

        if data.get("rt_cd") != "0":
            logger.warning(
                f"get_condition_search_result(seq={seq}) returned unexpected payload: {data}"
            )
            return []

        rows = data.get("output2") or data.get("output") or []
        if not rows:
            empty_key = f"{seq}:empty:{msg_cd}"
            now_ts = time.monotonic()
            last_ts = self._last_psearch_warn_ts.get(empty_key)
            if last_ts is None or (now_ts - last_ts) >= 30.0:
                self._last_psearch_warn_ts[empty_key] = now_ts
                logger.info(
                    f"get_condition_search_result(seq={seq}) rt_cd=0 msg_cd={msg_cd} returned 0 rows: {msg1}"
                )
        return rows

    # =========================================================================
    # 2. Account & Balance APIs
    # =========================================================================

    def get_balance(self) -> dict[str, Any]:
        """
        주식 잔고 및 계좌 평가현황 조회 (TR: VTTC8434R for VTS, TTTC8434R for REAL).
        """
        self.limiter.acquire_sync()
        url = f"{self.base_url}/uapi/domestic-stock/v1/trading/inquire-balance"
        tr_id = self.cfg.endpoints.tr_balance
        headers = self._get_headers(tr_id)
        params = {
            "CANO": self.cfg.account_no,
            "ACNT_PRDT_CD": self.cfg.account_prdt_cd,
            "AFHR_FLPR_YN": "N",
            "OFL_YN": "",
            "INQR_DVSN": "02",
            "UNPR_DVSN": "01",
            "FUND_STTL_ICLD_YN": "N",
            "FNCG_AMT_AUTO_RDPT_YN": "N",
            "PRCS_DVSN": "00",
            "CTX_AREA_FK100": "",
            "CTX_AREA_NK100": "",
        }
        resp = self._send_request("GET", url, headers=headers, params=params, timeout=10)
        resp.raise_for_status()
        data = resp.json()
        return {
            "holdings": data.get("output1") or [],
            "summary": (data.get("output2") or [{}])[0] if (data.get("output2") or []) else {},
        }

    def inquire_psbl_order(
        self,
        symbol: str = "005930",
        price: int = 0,
        order_type: str = "01",
    ) -> dict[str, Any]:
        """매수가능조회 (TR: VTTC8908R for VTS, TTTC8908R for REAL) — 실제 주문가능현금(ord_psbl_cash) 조회."""
        self.limiter.acquire_sync()
        url = f"{self.base_url}/uapi/domestic-stock/v1/trading/inquire-psbl-order"
        tr_id = "VTTC8908R" if getattr(self.cfg, "env", "real") == "vts" else "TTTC8908R"
        headers = self._get_headers(tr_id)
        params = {
            "CANO": self.cfg.account_no,
            "ACNT_PRDT_CD": self.cfg.account_prdt_cd,
            "PDNO": symbol,
            "ORD_UNPR": str(int(price)),
            "ORD_DVSN": order_type,
            "CMA_EVLU_AMT_ICLD_YN": "Y",
            "OVRS_ICLD_YN": "Y",
        }
        resp = self._send_request("GET", url, headers=headers, params=params, timeout=10)
        resp.raise_for_status()
        data = resp.json()
        return data.get("output") or {}

    # =========================================================================
    # 3. Order Execution APIs
    # =========================================================================

    def _resolve_order_exchange(
        self, symbol: str | None = None, exchange: str | None = None, order_no: str = ""
    ) -> str:
        """Selects order exchange: KRX for VTS/non-NXT stocks, SOR for NXT-eligible REAL stocks."""
        if exchange is not None:
            return exchange
        if getattr(self.cfg, "env", "real") == "vts":
            return "KRX"
        if order_no and order_no in self._order_exchanges:
            return self._order_exchanges[order_no]
        if symbol:
            nxt_syms = get_nxt_symbols()
            return "SOR" if (nxt_syms and symbol in nxt_syms) else "KRX"
        return "SOR"

    def _submit_cash_order(
        self,
        side: str,
        tr_id: str,
        symbol: str,
        qty: int,
        price: int = 0,
        order_type: str = "01",
        exchange: str | None = None,
    ) -> dict[str, Any]:
        """Submits BUY/SELL order with KRX routing for non-NXT and automatic KRX fallback on SOR rejection."""
        if price > 0:
            price = round_to_krx_tick(float(price), side=side)

        auto_exchange = exchange is None
        eff_exchange = self._resolve_order_exchange(symbol=symbol, exchange=exchange)
        url = f"{self.base_url}/uapi/domestic-stock/v1/trading/order-cash"
        type_str = (
            "MARKET"
            if order_type == "01"
            else ("BEST_LIMIT(03)" if order_type == "03" else f"LIMIT@{price}")
        )

        def _post(exch: str) -> dict[str, Any]:
            self.limiter.acquire_sync()
            body = {
                "CANO": self.cfg.account_no,
                "ACNT_PRDT_CD": self.cfg.account_prdt_cd,
                "PDNO": symbol,
                "ORD_DVSN": order_type,
                "ORD_QTY": str(qty),
                "ORD_UNPR": str(price),
                "EXCG_ID_DVSN_CD": exch,
            }
            headers = self._get_headers(tr_id)
            logger.info(f"Submitting {side} order ({exch}): {symbol} x {qty} @ {type_str}")
            resp = self._send_request("POST", url, headers=headers, json=body, timeout=5)
            resp.raise_for_status()
            return resp.json()

        data = _post(eff_exchange)
        if (
            auto_exchange
            and eff_exchange == "SOR"
            and data.get("rt_cd") != "0"
            and "SOR" in str(data.get("msg1", "")).upper()
        ):
            logger.warning(
                f"{side} order SOR rejected for {symbol} ({data.get('msg1')}); retrying on KRX..."
            )
            eff_exchange = "KRX"
            data = _post("KRX")

        if data.get("rt_cd") == "0":
            odno = str((data.get("output") or {}).get("ODNO") or "")
            if odno:
                self._order_exchanges[odno] = eff_exchange
        return data

    def order_cash_buy(
        self,
        symbol: str,
        qty: int,
        price: int = 0,
        order_type: str = "01",  # "01": 시장가, "00": 지정가, "03": 최유리지정가
        exchange: str | None = None,  # Defaults: "KRX" for VTS/non-NXT, "SOR" for NXT REAL
    ) -> dict[str, Any]:
        """
        현금 매수 주문 (TR: VTTC0012U for VTS, TTTC0012U for REAL).
        Conforms strictly to KRX tick rules via round_to_krx_tick.
        """
        return self._submit_cash_order(
            side="BUY",
            tr_id=self.cfg.endpoints.tr_buy,
            symbol=symbol,
            qty=qty,
            price=price,
            order_type=order_type,
            exchange=exchange,
        )

    def order_cash_sell(
        self,
        symbol: str,
        qty: int,
        price: int = 0,
        order_type: str = "01",  # "01": 시장가, "00": 지정가, "03": 최유리지정가
        exchange: str | None = None,  # Defaults: "KRX" for VTS/non-NXT, "SOR" for NXT REAL
    ) -> dict[str, Any]:
        """
        현금 매도 주문 (TR: VTTC0011U for VTS, TTTC0011U for REAL).
        Conforms strictly to KRX tick rules via round_to_krx_tick.
        """
        return self._submit_cash_order(
            side="SELL",
            tr_id=self.cfg.endpoints.tr_sell,
            symbol=symbol,
            qty=qty,
            price=price,
            order_type=order_type,
            exchange=exchange,
        )

    def order_cancel(
        self,
        order_no: str,
        org_no: str = "00000",
        qty: int = 0,
        cancel_all: bool = True,
        exchange: str | None = None,
        symbol: str = "",
    ) -> dict[str, Any]:
        """
        주문 취소 (TR: VTTC0013U for VTS, TTTC0013U for REAL).
        """
        exchange = self._resolve_order_exchange(
            symbol=symbol or None, exchange=exchange, order_no=order_no
        )

        self.limiter.acquire_sync()
        url = f"{self.base_url}/uapi/domestic-stock/v1/trading/order-rvsecncl"
        tr_id = self.cfg.endpoints.tr_cancel
        body = {
            "CANO": self.cfg.account_no,
            "ACNT_PRDT_CD": self.cfg.account_prdt_cd,
            "KRX_FWDG_ORD_ORGNO": org_no,
            "ORGN_ODNO": order_no,
            "ORD_DVSN": "00",
            "RVSE_CNCL_DVSN_CD": "02",  # 02: 취소
            "ORD_QTY": str(qty),
            "ORD_UNPR": "0",
            "QTY_ALL_ORD_YN": "Y" if cancel_all else "N",
            "EXCG_ID_DVSN_CD": exchange,
        }
        headers = self._get_headers(tr_id)

        logger.info(f"Submitting CANCEL order ({exchange}): ODNO={order_no}, ALL={cancel_all}")
        resp = self._send_request("POST", url, headers=headers, json=body, timeout=5)
        resp.raise_for_status()
        return resp.json()

    def inquire_daily_ccld(
        self,
        order_no: str | None = None,
        symbol: str = "",
        ccld_dvsn: str = "00",  # "00": 전체, "01": 체결, "02": 미체결
    ) -> list[dict[str, Any]]:
        """
        주식 일별 주문 체결/미체결 조회 (TR: VTTC0081R for VTS, TTTC0081R for REAL).
        Returns real fill details: order ID, symbol, executed shares, avg price, unfilled shares.
        """
        self.limiter.acquire_sync()
        url = f"{self.base_url}/uapi/domestic-stock/v1/trading/inquire-daily-ccld"
        tr_id = self.cfg.endpoints.tr_ccld
        headers = self._get_headers(tr_id)
        today_str = datetime.now(_KST).strftime("%Y%m%d")
        params = {
            "CANO": self.cfg.account_no,
            "ACNT_PRDT_CD": self.cfg.account_prdt_cd,
            "INQR_STRT_DT": today_str,
            "INQR_END_DT": today_str,
            "SLL_BUY_DVSN_CD": "00",  # 00: 전체, 01: 매도, 02: 매수
            "INQR_DVSN": "00",  # 00: 역순
            "PDNO": symbol,
            "CCLD_DVSN": ccld_dvsn,  # 00: 전체, 01: 체결, 02: 미체결
            "ORD_GNO_BRNO": "",
            "ODNO": order_no or "",
            "INQR_DVSN_3": "00",
            "INQR_DVSN_1": "",
            "CTX_AREA_FK100": "",
            "CTX_AREA_NK100": "",
            "EXCG_ID_DVSN_CD": "ALL" if getattr(self.cfg, "env", "real") == "real" else "KRX",
        }
        resp = self._send_request("GET", url, headers=headers, params=params, timeout=10)
        resp.raise_for_status()
        data = resp.json()
        return data.get("output1") or []
