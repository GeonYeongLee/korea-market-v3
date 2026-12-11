"""Offline KIS KR Spot adapter tests via FakeTransport (no network, no secrets)."""
from __future__ import annotations

import asyncio
import json as _json
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest

from adapters.common.transport import HttpResponse, IHttpTransport
from adapters.kis.kr_spot import KisKrSpotClient, parse_execution_notice, parse_tick_records
from adapters.kis.kr_spot.broker_orders import submit_rest_order
from adapters.kis.rest_client import KisApiError, KisRestClient
from adapters.kis.transport import KisCredentials, KisTokenManager
from app.preflight import mask_secret, run_spot_preflight_async
from core.accounts import AccountProfile
from core.assets import Currency
from core.models import OrderRequest, OrderSide, OrderType


class FakeTransport(IHttpTransport):
    """Scripted transport: records calls, returns queued responses by URL substring."""

    def __init__(self, routes):
        self.routes = routes
        self.calls = []
        self.seq = {}

    async def request(self, method, url, headers=None, params=None, json_body=None, timeout=10.0):
        self.calls.append({"method": method, "url": url, "headers": headers or {}, "params": params, "json_body": json_body})
        if any(k in url for k in self.seq):
            for k, lst in self.seq.items():
                if k in url and lst:
                    return lst.pop(0)
        for sub, resp in self.routes:
            if sub in url:
                return resp
        return HttpResponse(status_code=404, text="{}")

    async def close(self):
        return None


def _ok(payload):
    return HttpResponse(status_code=200, text=_json.dumps(payload), _json_data=payload)


def _profile(tmp_path: Path) -> AccountProfile:
    return AccountProfile(
        account_id="kis_kr_test",
        broker_type="kis_kr_spot",
        env="paper",
        currency=Currency.KRW,
        account_no="12345678",
        account_prdt_cd="01",
        credentials_ref={"app_key_env": "K1", "app_secret_env": "S1", "hts_id_env": "H1"},
        runtime_root=tmp_path,
    )


def _client(tmp_path: Path, routes):
    profile = _profile(tmp_path)
    creds = KisCredentials(app_key="ak", app_secret="as", hts_id="hid", account_no="12345678", account_prdt_cd="01")
    http = FakeTransport(routes)
    tok = KisTokenManager(profile, creds, http=http)
    tok._cached_token = "tok-1"
    tok._cached_expires_at = datetime.now(UTC) + timedelta(hours=2)
    client = KisRestClient(profile, http=http, token_mgr=tok, credentials=creds)
    return profile, client, http



def test_token_manager_cache_and_approval(tmp_path):
    profile = _profile(tmp_path)
    creds = KisCredentials(app_key="ak", app_secret="as", hts_id="hid", account_no="12345678", account_prdt_cd="01")
    http = FakeTransport([
        ("/oauth2/tokenP", _ok({"access_token": "tok-x", "expires_in": 86400})),
        ("/oauth2/Approval", _ok({"approval_key": "appr-x"})),
    ])
    tm = KisTokenManager(profile, creds, http=http)

    async def _scenario():
        assert await tm.get_access_token() == "tok-x"
        assert await tm.get_access_token() == "tok-x"
        assert sum(1 for c in http.calls if "tokenP" in c["url"]) == 1
        assert await tm.get_approval_key() == "appr-x"
        tm.invalidate_approval_key()
        assert await tm.get_approval_key() == "appr-x"
        assert sum(1 for c in http.calls if "Approval" in c["url"]) == 2

    asyncio.run(_scenario())


def test_rest_client_401_single_refresh(tmp_path):
    profile, client, http = _client(tmp_path, [
        ("/oauth2/tokenP", _ok({"access_token": "tok-2", "expires_in": 86400})),
    ])
    expired = HttpResponse(status_code=401, text='{"rt_cd":"1","msg_cd":"EGW00123","msg1":"expired"}', _json_data={"rt_cd": "1", "msg_cd": "EGW00123", "msg1": "expired"})
    http.seq["inquire-price"] = [expired, _ok({"rt_cd": "0", "output": {"stck_prpr": "71000"}})]
    spot = KisKrSpotClient(client)

    async def _scenario():
        out = await spot.get_current_price("005930", "J")
        assert out.get("stck_prpr") == "71000"
        assert any("tokenP" in c["url"] for c in http.calls)

    asyncio.run(_scenario())


def test_rest_client_business_error_no_retry(tmp_path):
    profile, client, http = _client(tmp_path, [])
    http.seq["/uapi/test"] = [HttpResponse(status_code=500, text='{"rt_cd":"1","msg1":"Business"}', _json_data={"rt_cd": "1", "msg1": "Business"})]

    async def _scenario():
        with pytest.raises(KisApiError):
            await client.request_json("GET", "/uapi/test", tr_id="X", allow_retry=True)
        assert sum(1 for c in http.calls if "/uapi/test" in c["url"]) == 1

    asyncio.run(_scenario())


def test_rest_client_transient_retry(tmp_path):
    profile, client, http = _client(tmp_path, [])
    http.seq["/uapi/test2"] = [HttpResponse(status_code=502, text="bad"), _ok({"rt_cd": "0", "output": {}})]

    async def _scenario():
        out = await client.request_json("GET", "/uapi/test2", tr_id="X", allow_retry=True)
        assert out.get("rt_cd") == "0"

    asyncio.run(_scenario())


def test_feed_parser_tick_neutral_fields():
    fields = ["005930", "090000", "70000", "70100", "69900", "70050", "70010", "70000", "70000", "69900", "", "69950", "10", "1000", "70000000", "", "", "", "120.0", "600", "720"]
    ticks = parse_tick_records("H0STCNT0", 1, "^".join(fields), datetime(2026, 12, 8, 9, 0, tzinfo=UTC))
    assert len(ticks) == 1
    t = ticks[0]
    assert t.regular_day_low == 69900.0 and t.day_low == 69900.0
    assert t.venue_metadata.get("tr_id") == "H0STCNT0"
    assert not hasattr(t, "krx_day_low")


def test_feed_parser_execution_notice_account_filter():
    fields = ["cust", "1234567801", "OD1", "005930", "02", "", "", "A005930", "005930", "10", "70000", "", "", "2"]
    notice = parse_execution_notice("0", "^".join(fields), None, None)
    assert notice is not None and notice["symbol"] == "005930"
    assert parse_execution_notice("0", "^".join(fields), None, None, expected_account_no="9999999901") is None
    assert parse_execution_notice("0", "only^three^fields", None, None) is None


def test_mask_secret():
    assert mask_secret("") == "N/A"
    assert mask_secret("1234567890", 4, 2).startswith("1234")
    assert mask_secret("1234567890", 4, 2).endswith("90")


def test_preflight_probe_order_guard(tmp_path):
    profile = _profile(tmp_path)
    routes = [
        ("/oauth2/tokenP", _ok({"access_token": "tok", "expires_in": 86400})),
        ("/oauth2/Approval", _ok({"approval_key": "appr"})),
        ("inquire-balance", _ok({"rt_cd": "0", "output1": [], "output2": [{"dnca_tot_amt": "1000000"}]})),
        ("inquire-daily-ccld", _ok({"rt_cd": "0", "output1": []})),
        ("psearch-title", _ok({"rt_cd": "0", "output2": []})),
        ("psearch-result", _ok({"rt_cd": "0", "output2": []})),
        ("inquire-price", _ok({"rt_cd": "0", "output": {"stck_prpr": "70000"}})),
    ]
    http = FakeTransport(routes)
    creds = KisCredentials(app_key="ak", app_secret="as", hts_id="hid", account_no="12345678", account_prdt_cd="01")
    tok = KisTokenManager(profile, creds, http=http)
    client = KisRestClient(profile, http=http, token_mgr=tok, credentials=creds)

    async def _scenario():
        ok, checks = await run_spot_preflight_async(profile, skip_ws=True, probe_order=True, confirm_yes=False, rest_client=client)
        assert checks["probe_order"]["status"] == "REFUSED"


class _FakeOrderClient:
    """Records order attempts; SOR rejects, KRX accepts."""

    def __init__(self) -> None:
        self.attempts: list[str] = []

    async def order_cash_sell(self, symbol, qty, price=0, order_type="01", exchange="KRX"):
        self.attempts.append(str(exchange))
        if exchange == "SOR":
            return {"rt_cd": "1", "msg_cd": "E001", "msg1": "SOR unavailable"}
        return {"rt_cd": "0", "output": {"ODNO": "12345"}}


def test_explicit_sor_market_exit_falls_back_to_krx():
    client = _FakeOrderClient()
    req = OrderRequest(
        symbol="005930", side=OrderSide.SELL, order_type=OrderType.MARKET,
        quantity=10, price=None, exchange="SOR", is_auction=True,
        is_entry=False, reduce_only=True, tag="KRX_0900_OPEN_EXIT",
    )

    async def _scenario():
        resp = await submit_rest_order(client, req, 0, exchange="SOR")
        assert resp.get("rt_cd") == "0"
        assert resp.get("_actual_exchange") == "KRX"
        assert client.attempts == ["SOR", "KRX"]

    asyncio.run(_scenario())
