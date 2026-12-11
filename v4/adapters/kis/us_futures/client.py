"""Async KIS overseas-futures REST client endpoints (OTFM*)."""
from __future__ import annotations

import logging
from datetime import datetime, timedelta
from typing import Any
from zoneinfo import ZoneInfo

from v4.adapters.kis.rest_client import KisRestClient
from v4.core.rules.cme_futures import CmeFuturesPolicy

logger = logging.getLogger("korea_market.v4.adapters.kis.us_futures.client")
KST = ZoneInfo("Asia/Seoul")
_POLICY = CmeFuturesPolicy()


class KisUsFuturesClient:
    """Overseas futures REST surface over the generic KisRestClient."""

    def __init__(self, rest: KisRestClient) -> None:
        self.rest = rest
        self.profile = rest.profile
        self.creds = rest.creds
        self.endpoints = rest.endpoints

    def resolve_symbol(self, root: str, as_of: datetime | None = None):
        d = as_of.date() if isinstance(as_of, datetime) else as_of
        return _POLICY.resolve_front_month(root, as_of=d, year_digits=2)

    async def inquire_margin(self) -> dict[str, Any]:
        return await self.rest.request_json(
            "GET", "/uapi/overseas-futureoption/v1/trading/inquire-deposit", tr_id="OTFM1411R",
            params={"CANO": self.creds.account_no, "ACNT_PRDT_CD": self.creds.account_prdt_cd or "08", "CRC_CD": "USD", "INQR_DT": datetime.now(KST).strftime("%Y%m%d")},
        )

    async def inquire_unpaid(self) -> list[dict[str, Any]]:
        data = await self.rest.request_json(
            "GET", "/uapi/overseas-futureoption/v1/trading/inquire-unpd", tr_id="OTFM1412R",
            params={"CANO": self.creds.account_no, "ACNT_PRDT_CD": self.creds.account_prdt_cd or "08", "FUOP_DVSN": "01", "CTX_AREA_FK100": "", "CTX_AREA_NK100": ""},
        )
        return data.get("output") or data.get("output1") or []

    async def inquire_daily_orders(self, open_only: bool = True) -> list[dict[str, Any]]:
        now = datetime.now(KST)
        data = await self.rest.request_json(
            "GET", "/uapi/overseas-futureoption/v1/trading/inquire-daily-order", tr_id="OTFM3120R",
            params={
                "CANO": self.creds.account_no, "ACNT_PRDT_CD": self.creds.account_prdt_cd or "08",
                "STRT_DT": (now - timedelta(days=1)).strftime("%Y%m%d"), "END_DT": now.strftime("%Y%m%d"),
                "FM_PDGR_CD": "", "CCLD_NCCS_DVSN_CD": "02" if open_only else "00",
                "SLL_BUY_DVSN_CD": "%%", "FUOP_DVSN": "00", "CTX_AREA_FK200": "", "CTX_AREA_NK200": "",
            },
        )
        return data.get("output") or data.get("output1") or []

    async def inquire_daily_fills(self) -> list[dict[str, Any]]:
        now = datetime.now(KST)
        data = await self.rest.request_json(
            "GET", "/uapi/overseas-futureoption/v1/trading/inquire-daily-ccld", tr_id="OTFM3122R",
            params={
                "CANO": self.creds.account_no, "ACNT_PRDT_CD": self.creds.account_prdt_cd or "08",
                "STRT_DT": (now - timedelta(days=1)).strftime("%Y%m%d"), "END_DT": now.strftime("%Y%m%d"),
                "FUOP_DVSN": "00", "FM_PDGR_CD": "", "SLL_BUY_DVSN_CD": "%%",
                "CTX_AREA_FK200": "", "CTX_AREA_NK200": "",
            },
        )
        return data.get("output") or data.get("output1") or []
