"""Async KIS KR Spot Domain REST Client (`v4/adapters/kis/kr_spot/client.py`)."""
from __future__ import annotations

import logging
from datetime import datetime, timedelta
from typing import Any, Dict, List, Optional
from zoneinfo import ZoneInfo

from v4.adapters.kis.kr_spot.venue import KisVenueResolver
from v4.adapters.kis.rest_client import KisRestClient
from v4.core.assets import RoundingMode
from v4.core.rules import KrxEquityMarketRules

logger = logging.getLogger("korea_market.v4.adapters.kis.kr_spot.client")
KST = ZoneInfo("Asia/Seoul")
_KRX_RULES = KrxEquityMarketRules()


class KisKrSpotClient:
    """Async KR Spot REST endpoints built over generic `KisRestClient`."""

    def __init__(self, rest: KisRestClient, venue: Optional[KisVenueResolver] = None) -> None:
        self.rest = rest
        self.venue = venue or KisVenueResolver()
        self.profile = rest.profile
        self.creds = rest.creds
        self.endpoints = rest.endpoints
        self._order_exchanges: Dict[str, str] = {}

    async def _volume_rank_single(self, market_div: str, market: str, rank_sort: str, exclude_target: str) -> List[Dict[str, Any]]:
        data = await self.rest.request_json(
            "GET", "/uapi/domestic-stock/v1/quotations/volume-rank", tr_id="FHPST01710000",
            params={
                "FID_COND_MRKT_DIV_CODE": market_div, "FID_COND_SCR_DIV_CODE": "20171",
                "FID_INPUT_ISCD": market, "FID_DIV_CLS_CODE": "0", "FID_BLNG_CLS_CODE": rank_sort,
                "FID_TRGT_CLS_CODE": "111111111", "FID_TRGT_EXLS_CLS_CODE": exclude_target,
                "FID_INPUT_PRICE_1": "", "FID_INPUT_PRICE_2": "", "FID_VOL_CNT": "", "FID_INPUT_DATE_1": "",
            },
        )
        return (data.get("output") or []) if str(data.get("rt_cd", "")) == "0" else []

    async def get_volume_rank(
        self, market: str = "0000", rank_sort: str = "3", market_div: str = "UN", exclude_target: str = "0000001000",
    ) -> List[Dict[str, Any]]:
        if market_div in ("J", "NX", "W"):
            return await self._volume_rank_single(market_div, market, rank_sort, exclude_target)
        krx_items = await self._volume_rank_single("J", market, rank_sort, exclude_target)
        nxt_items = await self._volume_rank_single("NX", market, rank_sort, exclude_target)
        merged: Dict[str, Dict[str, Any]] = {}
        for it in krx_items:
            code = it.get("mksc_shrn_iscd") or it.get("stck_shrn_iscd")
            if not code:
                continue
            to, vol = float(it.get("acml_tr_pbmn") or 0.0), int(float(it.get("acml_vol") or 0))
            cp = dict(it)
            cp.update({"_krx_to": to, "_nxt_to": 0.0, "_tot_to": to, "acml_tr_pbmn": str(int(to)), "acml_vol": str(vol)})
            merged[code] = cp
        for it in nxt_items:
            code = it.get("mksc_shrn_iscd") or it.get("stck_shrn_iscd")
            if not code:
                continue
            to, vol = float(it.get("acml_tr_pbmn") or 0.0), int(float(it.get("acml_vol") or 0))
            if code in merged:
                merged[code]["_nxt_to"] = to
                merged[code]["_tot_to"] += to
                merged[code]["acml_tr_pbmn"] = str(int(merged[code]["_tot_to"]))
                merged[code]["acml_vol"] = str(int(merged[code]["acml_vol"]) + vol)
            else:
                cp = dict(it)
                cp.update({"_krx_to": 0.0, "_nxt_to": to, "_tot_to": to, "acml_tr_pbmn": str(int(to)), "acml_vol": str(vol)})
                merged[code] = cp
        ranked = sorted(merged.values(), key=lambda x: x.get("_tot_to", 0.0), reverse=True)
        for idx, item in enumerate(ranked, 1):
            item["data_rank"] = str(idx)
        return ranked

    async def get_current_price(self, symbol: str, market_div: str = "UN") -> Dict[str, Any]:
        data = await self.rest.request_json(
            "GET", "/uapi/domestic-stock/v1/quotations/inquire-price", tr_id="FHKST01010100",
            params={"FID_COND_MRKT_DIV_CODE": market_div, "FID_INPUT_ISCD": symbol}, timeout=5.0,
        )
        return data.get("output") or {}

    async def get_daily_bars(self, symbol: str, days: int = 90, market_div: str = "J") -> List[Dict[str, Any]]:
        end_dt = datetime.now(KST)
        start_dt = end_dt - timedelta(days=max(30, int(days * 1.6)))
        data = await self.rest.request_json(
            "GET", "/uapi/domestic-stock/v1/quotations/inquire-daily-itemchartprice", tr_id="FHKST03010100",
            params={
                "FID_COND_MRKT_DIV_CODE": market_div, "FID_INPUT_ISCD": symbol,
                "FID_INPUT_DATE_1": start_dt.strftime("%Y%m%d"), "FID_INPUT_DATE_2": end_dt.strftime("%Y%m%d"),
                "FID_PERIOD_DIV_CODE": "D", "FID_ORG_ADJ_PRC": "0",
            }, timeout=5.0,
        )
        return data.get("output2") or []

    async def get_today_minute_bars(
        self, symbol: str, to_hour: Optional[str] = None, market_div: str = "J", allow_fallback: bool = True,
    ) -> List[Dict[str, Any]]:
        raw_hour = to_hour or datetime.now(KST).strftime("%H%M%S")
        hour_str = "153000" if raw_hour > "153000" else raw_hour

        async def _fetch(m_div: str) -> List[Dict[str, Any]]:
            data = await self.rest.request_json(
                "GET", "/uapi/domestic-stock/v1/quotations/inquire-time-itemchartprice", tr_id="FHKST03010200",
                params={
                    "FID_COND_MRKT_DIV_CODE": m_div, "FID_INPUT_ISCD": symbol,
                    "FID_INPUT_HOUR_1": hour_str, "FID_PW_DATA_INCU_YN": "N", "FID_ETC_CLS_CODE": "",
                }, timeout=5.0,
            )
            if str(data.get("rt_cd", "")) != "0":
                return []
            return [b for b in (data.get("output2") or []) if float(b.get("cntg_vol") or b.get("volume") or 0) > 0]

        bars = await _fetch(market_div)
        if not bars and allow_fallback:
            bars = await _fetch("J" if market_div != "J" else "UN")
        return bars

    async def get_condition_search_title(self) -> List[Dict[str, Any]]:
        data = await self.rest.request_json(
            "GET", "/uapi/domestic-stock/v1/quotations/psearch-title", tr_id="HHKST03900300",
            params={"user_id": self.creds.hts_id},
        )
        return (data.get("output2") or data.get("output") or []) if str(data.get("rt_cd", "")) == "0" else []

    async def get_condition_search_result(self, seq: str = "0") -> List[Dict[str, Any]]:
        data = await self.rest.request_json(
            "GET", "/uapi/domestic-stock/v1/quotations/psearch-result", tr_id="HHKST03900400",
            params={"user_id": self.creds.hts_id, "seq": str(seq)}, raise_on_error_http=False,
        )
        if str(data.get("rt_cd", "")) != "0":
            return []
        return data.get("output2") or data.get("output") or []

    async def get_balance(self) -> Dict[str, Any]:
        data = await self.rest.request_json(
            "GET", "/uapi/domestic-stock/v1/trading/inquire-balance", tr_id=self.endpoints.tr_balance,
            params={
                "CANO": self.creds.account_no, "ACNT_PRDT_CD": self.creds.account_prdt_cd,
                "AFHR_FLPR_YN": "N", "OFL_YN": "", "INQR_DVSN": "02", "UNPR_DVSN": "01",
                "FUND_STTL_ICLD_YN": "N", "FNCG_AMT_AUTO_RDPT_YN": "N", "PRCS_DVSN": "00",
                "CTX_AREA_FK100": "", "CTX_AREA_NK100": "",
            },
        )
        return {
            "holdings": data.get("output1") or [],
            "summary": (data.get("output2") or [{}])[0] if (data.get("output2") or []) else {},
        }

    def _resolve_exch(self, symbol: Optional[str] = None, exchange: Optional[str] = None, order_no: str = "") -> str:
        if exchange is not None:
            return exchange
        if self.profile.env == "paper":
            return "KRX"
        if order_no and order_no in self._order_exchanges:
            return self._order_exchanges[order_no]
        if symbol:
            return self.venue.order_exchange(symbol, env=self.profile.env)
        return "SOR"

    async def _submit_cash(
        self, side: str, tr_id: str, symbol: str, qty: int, price: int = 0, order_type: str = "01", exchange: Optional[str] = None
    ) -> Dict[str, Any]:
        if price > 0:
            price = int(_KRX_RULES.round_price(float(price), side=side, mode=RoundingMode.PASSIVE))
        eff_exch = self._resolve_exch(symbol=symbol, exchange=exchange)
        data = await self.rest.request_json(
            "POST", "/uapi/domestic-stock/v1/trading/order-cash", tr_id=tr_id,
            json_body={
                "CANO": self.creds.account_no, "ACNT_PRDT_CD": self.creds.account_prdt_cd,
                "PDNO": symbol, "ORD_DVSN": order_type, "ORD_QTY": str(qty),
                "ORD_UNPR": str(price), "EXCG_ID_DVSN_CD": eff_exch,
            }, timeout=5.0, raise_on_error_http=True,
        )
        if str(data.get("rt_cd", "")) == "0":
            odno = str((data.get("output") or {}).get("ODNO") or "")
            if odno:
                self._order_exchanges[odno] = eff_exch
        return data

    async def order_cash_buy(self, symbol: str, qty: int, price: int = 0, order_type: str = "01", exchange: Optional[str] = None) -> Dict[str, Any]:
        return await self._submit_cash("BUY", self.endpoints.tr_buy, symbol, qty, price, order_type, exchange)

    async def order_cash_sell(self, symbol: str, qty: int, price: int = 0, order_type: str = "01", exchange: Optional[str] = None) -> Dict[str, Any]:
        return await self._submit_cash("SELL", self.endpoints.tr_sell, symbol, qty, price, order_type, exchange)

    async def order_cancel(
        self, order_no: str, org_no: str = "00000", qty: int = 0, cancel_all: bool = True, exchange: Optional[str] = None, symbol: str = "",
    ) -> Dict[str, Any]:
        eff_exch = self._resolve_exch(symbol=symbol or None, exchange=exchange, order_no=order_no)
        return await self.rest.request_json(
            "POST", "/uapi/domestic-stock/v1/trading/order-rvsecncl", tr_id=self.endpoints.tr_cancel,
            json_body={
                "CANO": self.creds.account_no, "ACNT_PRDT_CD": self.creds.account_prdt_cd,
                "KRX_FWDG_ORD_ORGNO": org_no, "ORGN_ODNO": order_no, "ORD_DVSN": "00",
                "RVSN_CNCL_DVSN_CD": "02", "ORD_QTY": str(qty), "ORD_UNPR": "0",
                "QTY_ALL_ORD_YN": "Y" if cancel_all else "N", "EXCG_ID_DVSN_CD": eff_exch,
            }, timeout=5.0, raise_on_error_http=True,
        )

    async def inquire_daily_ccld(self, order_no: Optional[str] = None, symbol: str = "", ccld_dvsn: str = "00") -> List[Dict[str, Any]]:
        today_str = datetime.now(KST).strftime("%Y%m%d")
        data = await self.rest.request_json(
            "GET", "/uapi/domestic-stock/v1/trading/inquire-daily-ccld", tr_id=self.endpoints.tr_ccld,
            params={
                "CANO": self.creds.account_no, "ACNT_PRDT_CD": self.creds.account_prdt_cd,
                "INQR_STRT_DT": today_str, "INQR_END_DT": today_str, "SLL_BUY_DVSN_CD": "00",
                "INQR_DVSN": "00", "PDNO": symbol, "CCLD_DVSN": ccld_dvsn, "ORD_GNO_BRNO": "",
                "ODNO": order_no or "", "INQR_DVSN_3": "00", "INQR_DVSN_1": "",
                "CTX_AREA_FK100": "", "CTX_AREA_NK100": "",
                "EXCG_ID_DVSN_CD": "ALL" if self.profile.env == "live" else "KRX",
            },
        )
        return data.get("output1") or []
