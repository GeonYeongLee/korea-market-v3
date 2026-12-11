"""Async KIS REST Client with 401/EGW00123 Single Refresh Retry & Backoff (`v4/adapters/kis/rest_client.py`)."""
from __future__ import annotations

import asyncio
import logging
import random
import time
from typing import Any, Dict, Optional

from v4.adapters.common.transport import HttpResponse, IHttpTransport, RequestsHttpTransport
from v4.adapters.kis.telemetry import KisTelemetry
from v4.adapters.kis.transport import (
    KisCredentials,
    KisEndpoints,
    KisRateLimiter,
    KisTokenManager,
    get_kis_rate_limiter,
)
from v4.core.accounts import AccountProfile

logger = logging.getLogger("korea_market.v4.adapters.kis.rest_client")

_TOKEN_EXPIRED_CODES = frozenset({"EGW00123", "EGW00121"})


class KisApiError(RuntimeError):
    """Structured KIS Open API HTTP / business error."""

    def __init__(
        self,
        message: str,
        *,
        status_code: int = 0,
        rt_cd: str = "",
        msg_cd: str = "",
        msg1: str = "",
        payload: Optional[Dict[str, Any]] = None,
    ) -> None:
        super().__init__(message)
        self.status_code = status_code
        self.rt_cd = rt_cd
        self.msg_cd = msg_cd
        self.msg1 = msg1
        self.payload = payload or {}


class KisRestClient:
    """Async KIS REST transport client handling TPS pacing, 401 token refresh, 429/5xx retry, and telemetry."""

    def __init__(
        self,
        profile: AccountProfile,
        *,
        http: Optional[IHttpTransport] = None,
        token_mgr: Optional[KisTokenManager] = None,
        limiter: Optional[KisRateLimiter] = None,
        telemetry: Optional[KisTelemetry] = None,
        credentials: Optional[KisCredentials] = None,
    ) -> None:
        self.profile = profile
        self.creds = credentials or KisCredentials.from_profile(profile)
        self.endpoints = KisEndpoints.for_env(profile.env)
        self.http: IHttpTransport = http or RequestsHttpTransport()
        self.token_mgr = token_mgr or KisTokenManager(profile, self.creds, http=self.http)
        default_tps = 14.0 if profile.env == "live" else 2.0
        self.limiter = limiter or get_kis_rate_limiter(
            self.creds.app_key or profile.account_id,
            float(profile.rate_limit_tps or default_tps),
        )
        self.telemetry = telemetry or KisTelemetry(profile.log_dir)

    @property
    def base_url(self) -> str:
        return self.endpoints.rest_url

    async def build_headers(self, tr_id: str, *, force_refresh_token: bool = False, hashkey: str = "") -> Dict[str, str]:
        token = await self.token_mgr.get_access_token(force_refresh=force_refresh_token)
        headers = {
            "content-type": "application/json; charset=utf-8",
            "authorization": f"Bearer {token}",
            "appkey": self.creds.app_key,
            "appsecret": self.creds.app_secret,
            "tr_id": tr_id,
            "custtype": "P",
        }
        if hashkey:
            headers["hashkey"] = hashkey
        return headers

    async def compute_hashkey(self, body: Dict[str, Any], timeout: float = 5.0) -> str:
        await self.limiter.acquire_async()
        resp = await self.http.request(
            "POST",
            f"{self.base_url}/uapi/hashkey",
            headers={
                "content-type": "application/json",
                "appkey": self.creds.app_key,
                "appsecret": self.creds.app_secret,
            },
            json_body=body,
            timeout=timeout,
        )
        if resp.status_code != 200:
            raise KisApiError(f"hashkey failed HTTP {resp.status_code}", status_code=resp.status_code)
        return str(resp.json().get("HASH") or "")

    @staticmethod
    def _parse_meta(resp: HttpResponse) -> tuple[Dict[str, Any], str, str, str]:
        try:
            data = resp.json()
            if isinstance(data, dict):
                return (
                    data,
                    str(data.get("rt_cd", "")),
                    str(data.get("msg_cd", "")),
                    str(data.get("msg1", "")),
                )
        except Exception:
            pass
        return {}, "", "", ""

    async def request_json(
        self,
        method: str,
        path: str,
        *,
        tr_id: str = "",
        params: Optional[Dict[str, Any]] = None,
        json_body: Optional[Dict[str, Any]] = None,
        timeout: float = 10.0,
        allow_retry: bool = True,
        raise_on_error_http: bool = True,
        hashkey: str = "",
    ) -> Dict[str, Any]:
        """Executes a KIS REST call with TPS limiting, single 401/EGW00123 refresh, and transient retry."""
        url = path if path.startswith("http") else f"{self.base_url}{path}"
        t0 = time.perf_counter()
        status_code, rt_cd, msg_cd, msg1 = 0, "", "", ""
        token_refreshed = False
        max_attempts = 3 if allow_retry else 1
        backoffs = (0.2, 0.5)
        last_resp: Optional[HttpResponse] = None
        last_data: Dict[str, Any] = {}

        try:
            attempt = 0
            while attempt < max_attempts:
                attempt += 1
                await self.limiter.acquire_async()
                headers = await self.build_headers(tr_id, force_refresh_token=False, hashkey=hashkey)
                resp = await self.http.request(
                    method.upper(), url, headers=headers, params=params, json_body=json_body, timeout=timeout
                )
                last_resp = resp
                status_code = resp.status_code
                data, rt_cd, msg_cd, msg1 = self._parse_meta(resp)
                last_data = data

                # Single token refresh on HTTP 401 or EGW00123/EGW00121 expiry
                is_auth_expired = status_code == 401 or msg_cd in _TOKEN_EXPIRED_CODES
                if is_auth_expired and not token_refreshed:
                    token_refreshed = True
                    await self.token_mgr.get_access_token(force_refresh=True)
                    headers = await self.build_headers(tr_id, force_refresh_token=False, hashkey=hashkey)
                    resp = await self.http.request(
                        method.upper(), url, headers=headers, params=params, json_body=json_body, timeout=timeout
                    )
                    last_resp = resp
                    status_code = resp.status_code
                    data, rt_cd, msg_cd, msg1 = self._parse_meta(resp)
                    last_data = data

                is_rate_limited = status_code == 429 or msg_cd == "EGW00201" or ("초당 거래건수를 초과" in msg1)
                if is_rate_limited and attempt < max_attempts:
                    await asyncio.sleep(0.35 * (2 ** (attempt - 1)) + random.uniform(0.02, 0.08))
                    continue

                is_business_err = rt_cd == "1" and bool(msg1) and not is_rate_limited
                if status_code in (500, 502, 503, 504) and not is_business_err and attempt < max_attempts:
                    delay = backoffs[attempt - 1] if (attempt - 1) < len(backoffs) else 0.5
                    await asyncio.sleep(delay)
                    continue
                break

            if status_code >= 400 and raise_on_error_http:
                raise KisApiError(
                    f"KIS HTTP {status_code}: msg_cd={msg_cd} msg1={msg1 or (last_resp.text[:160] if last_resp else '')}",
                    status_code=status_code, rt_cd=rt_cd, msg_cd=msg_cd, msg1=msg1, payload=last_data,
                )
            return last_data
        finally:
            endpoint = path if not path.startswith("http") else url.replace(self.base_url, "")
            self.telemetry.record_api_call(
                endpoint=endpoint, method=method, params=params, body=json_body,
                status_code=status_code, rt_cd=rt_cd, msg1=msg1,
                latency_ms=(time.perf_counter() - t0) * 1000.0,
                extra={"msg_cd": msg_cd} if msg_cd else None,
            )
