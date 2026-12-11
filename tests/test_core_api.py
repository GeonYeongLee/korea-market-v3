"""
Unit tests for Core KIS Live Trading API, Configuration, Rate Limiter, CLI & Preflight infrastructure.
"""
from __future__ import annotations

import asyncio
import json
import sys
import threading
from unittest.mock import MagicMock, patch

import pytest

import check_live_readiness
from check_live_readiness import mask_string
from config.settings import KISEndpoints, Settings, switch_env
from core.auth import TokenManager
from core.krx_symbols import (
    get_krx_code_map,
    get_krx_name_map,
    get_name_by_symbol,
    get_symbol_by_name,
)
from core.rate_limiter import RateLimiter, get_rate_limiter, reset_rate_limiters
from core.rest_client import KISRestClient
from core.telemetry import TelemetryManager
from main import main
from v4.models import Position


def test_settings_dual_environment():
    # Test VTS endpoints
    vts_ep = KISEndpoints.create("vts")
    assert "openapivts.koreainvestment.com" in vts_ep.rest_url
    assert vts_ep.tr_buy == "VTTC0012U"
    assert vts_ep.tr_sell == "VTTC0011U"
    assert vts_ep.tr_cancel == "VTTC0013U"
    assert vts_ep.tr_balance == "VTTC8434R"

    # Test REAL endpoints
    real_ep = KISEndpoints.create("real")
    assert "openapi.koreainvestment.com" in real_ep.rest_url
    assert real_ep.tr_buy == "TTTC0012U"
    assert real_ep.tr_sell == "TTTC0011U"
    assert real_ep.tr_cancel == "TTTC0013U"
    assert real_ep.tr_balance == "TTTC8434R"

    # Test switch_env
    s = Settings()
    s.switch_env("real")
    assert s.env == "real"
    assert s.kis_env == "real"
    assert s.kis_is_virtual is False

    s.switch_env("vts")
    assert s.env == "vts"
    assert s.kis_env == "vts"
    assert s.kis_is_virtual is True

    # Module-level switch_env
    switched = switch_env("vts")
    assert switched.env == "vts"


def test_rate_limiter_token_bucket():
    reset_rate_limiters()
    # VTS rate limiter singleton: 1.8 TPS, capacity 1.0
    limiter_vts = get_rate_limiter("vts")
    assert limiter_vts is get_rate_limiter("VTS")
    assert limiter_vts.rate == pytest.approx(1.8)
    assert limiter_vts.capacity == pytest.approx(1.0)

    # REAL rate limiter singleton: 12.0 TPS, capacity 2.0, 80ms micro-burst spacing
    limiter_real = get_rate_limiter("real")
    assert limiter_real is get_rate_limiter("REAL")
    assert limiter_real is not limiter_vts
    assert limiter_real.rate == pytest.approx(12.0)
    assert limiter_real.capacity == pytest.approx(2.0)
    assert limiter_real.min_interval_sec == pytest.approx(0.08)

    # Sync acquire
    fast_limiter = RateLimiter(rate=100.0, capacity=10.0)
    fast_limiter.acquire_sync(1.0)
    assert fast_limiter.tokens <= 10.0

    # Async acquire
    async def _async_test():
        await fast_limiter.acquire_async(1.0)

    asyncio.run(_async_test())


def test_rate_limiter_sync_async_thread_safety():
    limiter = RateLimiter(rate=50.0, capacity=50.0)

    async def run_async():
        for _ in range(20):
            await limiter.acquire_async(1.0)

    def run_sync():
        for _ in range(20):
            limiter.acquire_sync(1.0)

    t = threading.Thread(target=run_sync)
    t.start()
    asyncio.run(run_async())
    t.join()
    assert limiter.tokens < 50.0


def test_auth_token_manager(tmp_path):
    cfg = Settings()
    cfg.token_cache_dir = tmp_path / ".tokens"
    tm = TokenManager(cfg)

    # Test key hash
    key_hash = tm._get_key_hash()
    assert isinstance(key_hash, str)
    assert len(key_hash) == 12

    # Test atomic write helper
    test_file = tmp_path / ".tokens" / "test_atomic.json"
    tm._atomic_write_json(test_file, {"foo": "bar"})
    assert test_file.exists()
    with open(test_file, "r", encoding="utf-8") as f:
        data = json.load(f)
    assert data == {"foo": "bar"}


def test_rest_client_krx_tick_conformance():
    cfg = Settings()
    limiter = RateLimiter(rate=100.0, capacity=10.0)
    client = KISRestClient(cfg=cfg, limiter=limiter)

    with patch.object(client.session, "post") as mock_post:
        mock_resp = MagicMock()
        mock_resp.json.return_value = {"rt_cd": "0", "msg1": "OK"}
        mock_post.return_value = mock_resp

        with patch.object(client.token_mgr, "get_access_token", return_value="dummy_token"):
            # Test BUY order: price 15234 -> should round floor to 15230 (tick=10 for 5,000~20,000)
            client.order_cash_buy(symbol="005930", qty=10, price=15234, order_type="00")
            called_body = mock_post.call_args[1]["json"]
            assert called_body["ORD_UNPR"] == "15230"
            assert called_body["ORD_QTY"] == "10"
            assert called_body["PDNO"] == "005930"

            # Test SELL order: price 15234 -> should round ceil to 15240
            client.order_cash_sell(symbol="005930", qty=10, price=15234, order_type="00")
            called_body = mock_post.call_args[1]["json"]
            assert called_body["ORD_UNPR"] == "15240"


def test_real_orders_do_not_call_deprecated_hashkey():
    """Verify real-env buy, sell, and cancel orders never call /uapi/hashkey or send a hashkey header."""
    client = KISRestClient(cfg=Settings(env="real"), limiter=RateLimiter(rate=1000.0, capacity=100.0))
    captured_urls: list[str] = []
    captured_headers: list[dict[str, str]] = []

    def fake_send(method, url, headers=None, params=None, json=None, timeout=10):
        captured_urls.append(str(url))
        captured_headers.append(dict(headers or {}))
        resp = MagicMock()
        resp.status_code = 200
        resp.json.return_value = {"rt_cd": "0", "output": {"ODNO": "0001234"}}
        return resp

    with patch.object(client.token_mgr, "get_access_token", return_value="test_token"), \
         patch.object(client, "_send_request", side_effect=fake_send):
        r1 = client.order_cash_buy("005930", qty=1, price=50000, order_type="00")
        r2 = client.order_cash_sell("005930", qty=1, price=50000, order_type="00")
        r3 = client.order_cancel("0001234", qty=1)

    assert r1["rt_cd"] == "0" and r2["rt_cd"] == "0" and r3["rt_cd"] == "0"
    assert len(captured_urls) == 3
    for u in captured_urls:
        assert "/uapi/hashkey" not in u
    for hdrs in captured_headers:
        assert "hashkey" not in {k.lower() for k in hdrs}


def test_send_request_skips_retry_on_business_http_500():
    """Deterministic KIS HTTP 500 with rt_cd='1' & msg1 must NOT trigger transient retry sleeps."""
    client = KISRestClient(cfg=Settings(env="real"), limiter=RateLimiter(rate=1000.0, capacity=100.0))
    biz_resp = MagicMock()
    biz_resp.status_code = 500
    biz_resp.json.return_value = {"rt_cd": "1", "msg_cd": "EGW0000", "msg1": "Business error"}

    with patch.object(client.session, "post", return_value=biz_resp) as mock_post, \
         patch("core.rest_client.time.sleep") as mock_sleep:
        resp = client._send_request("POST", "https://example.com/order", json={"a": 1})

    assert resp is biz_resp
    assert mock_post.call_count == 1
    mock_sleep.assert_not_called()


def test_rest_client_transient_5xx_retry():
    """Verify KISRestClient retries transient 500/502/503/504 errors up to 3 times."""
    client = KISRestClient(cfg=Settings(env="real"), limiter=RateLimiter(rate=1000.0, capacity=100.0))
    attempts = 0

    def mock_get(url, headers=None, params=None, timeout=10):
        nonlocal attempts
        attempts += 1
        resp = MagicMock()
        if attempts < 3:
            resp.status_code = 502
            resp.json.return_value = {"rt_cd": "502", "msg1": "Bad Gateway"}
        else:
            resp.status_code = 200
            resp.json.return_value = {"rt_cd": "0", "msg1": "Success"}
        return resp

    with patch.object(client.session, "get", side_effect=mock_get), \
         patch("core.rest_client.time.sleep", return_value=None):
        resp = client._send_request("GET", "https://api.test/test")
        assert attempts == 3
        assert resp.status_code == 200


def test_rest_client_exchange_default():
    vts_client = KISRestClient(cfg=Settings(env="vts"), limiter=RateLimiter(rate=100.0, capacity=10.0))
    real_client = KISRestClient(cfg=Settings(env="real"), limiter=RateLimiter(rate=100.0, capacity=10.0))

    with patch.object(vts_client.session, "post") as mock_vts_post, \
         patch.object(real_client.session, "post") as mock_real_post:
        mock_resp = MagicMock()
        mock_resp.json.return_value = {"rt_cd": "0"}
        mock_vts_post.return_value = mock_resp
        mock_real_post.return_value = mock_resp

        with patch.object(vts_client.token_mgr, "get_access_token", return_value="tok"), \
             patch.object(real_client.token_mgr, "get_access_token", return_value="tok"):
            vts_client.order_cash_buy("005930", qty=10, price=50000)
            assert mock_vts_post.call_args[1]["json"]["EXCG_ID_DVSN_CD"] == "KRX"

            real_client.order_cash_buy("005930", qty=10, price=50000)
            assert mock_real_post.call_args[1]["json"]["EXCG_ID_DVSN_CD"] == "SOR"


def test_rest_client_volume_rank_no_small_krw_inflation():
    """Verify <100M KRW turnover is NOT multiplied by 1,000,000 in UN merge."""
    client = KISRestClient(cfg=Settings(env="vts"), limiter=RateLimiter(rate=100.0, capacity=10.0))
    with patch.object(
        client,
        "_fetch_volume_rank_single",
        side_effect=[
            [{"mksc_shrn_iscd": "005930", "acml_tr_pbmn": "50000000", "acml_vol": "1000"}],
            [],
        ],
    ):
        items = client.get_volume_rank(market_div="UN")
        assert len(items) == 1
        assert items[0]["_tot_to"] == 50_000_000.0


def test_position_low_water_mark_initialization():
    pos = Position(symbol="005930", quantity=10, avg_price=50000.0)
    assert pos.high_water_mark == 50000.0
    assert pos.low_water_mark == 50000.0

    pos2 = Position(symbol="005930", quantity=10, avg_price=50000.0, low_water_mark=48000.0)
    assert pos2.low_water_mark == 48000.0


def test_telemetry_manager(tmp_path):
    tm = TelemetryManager(logs_dir=tmp_path / "logs")
    tm.set_audit_enabled(True)

    # 1. Record scanner evaluation
    tm.record_scanner_evaluation(
        symbol="005930",
        name="삼성전자",
        open_gain_pct=2.5,
        turnover_krw=10000000000,
        day_open=74000,
        current_price=75850,
        day_low=73500,
        mae_pct=-0.68,
        decision="PROMOTED",
        reason="Morning surge",
    )
    assert tm.scanner_audit_file.exists()
    with open(tm.scanner_audit_file, "r", encoding="utf-8") as f:
        line = f.readline()
        record = json.loads(line)
        assert record["symbol"] == "005930"
        assert record["decision"] == "PROMOTED"

    # 2. Record minutely snapshot
    candidates = [
        {
            "rank": 1,
            "symbol": "005930",
            "name": "삼성전자",
            "open_gain_pct": 2.5,
            "turnover_krw": 10000000000,
            "turnover_eok": 100.0,
            "day_open": 74000,
            "current_price": 75850,
            "day_low": 73500,
            "mae_pct": -0.68,
            "status": "PROMOTED",
            "reason": "Top Turnover",
        }
    ]
    tm.record_minutely_scanner_snapshot("090500", candidates, ["005930"])
    assert tm.scanner_1min_file.exists()

    # 3. Record trade event
    tm.record_trade_event("BREAKOUT_TRIGGERED", "005930", {"price": 75850, "qty": 10})
    assert tm.trades_audit_file.exists()
    with open(tm.trades_audit_file, "r", encoding="utf-8") as f:
        line = f.readline()
        record = json.loads(line)
        assert record["event_type"] == "BREAKOUT_TRIGGERED"
        assert record["price"] == 75850


def test_krx_symbols():
    name_map = get_krx_name_map()
    assert isinstance(name_map, dict)
    assert len(name_map) > 0
    assert "005930" in name_map
    assert name_map["005930"] == "삼성전자"

    code_map = get_krx_code_map()
    assert isinstance(code_map, dict)
    assert code_map.get("삼성전자") == "005930"

    assert get_name_by_symbol("005930") == "삼성전자"
    assert get_symbol_by_name("삼성전자") == "005930"


def test_approval_key_in_memory_lifecycle(tmp_path):
    """
    Verifies WebSocket approval key is strictly held in memory and never written to disk,
    and invalidate_approval_key() properly forces re-acquisition.
    """
    cfg = Settings()
    cfg.token_cache_dir = tmp_path / ".tokens"
    tm = TokenManager(cfg)

    with patch("requests.post") as mock_post:
        mock_resp = MagicMock()
        mock_resp.status_code = 200
        mock_resp.json.return_value = {"approval_key": "app_key_111"}
        mock_post.return_value = mock_resp

        # First request
        key1 = tm.get_approval_key()
        assert key1 == "app_key_111"
        assert mock_post.call_count == 1

        # Confirm NO approval file is written to disk
        approval_files = list(cfg.token_cache_dir.glob("approval_*.json"))
        assert len(approval_files) == 0

        # Second request: served from in-memory cache
        mock_resp.json.return_value = {"approval_key": "app_key_222"}
        key2 = tm.get_approval_key()
        assert key2 == "app_key_111"
        assert mock_post.call_count == 1

        # Invalidate approval key
        tm.invalidate_approval_key()
        assert tm._cached_approval_key is None

        # Third request: acquires new approval key
        key3 = tm.get_approval_key()
        assert key3 == "app_key_222"
        assert mock_post.call_count == 2
        assert len(list(cfg.token_cache_dir.glob("approval_*.json"))) == 0


def test_mask_string():
    assert mask_string("") == "N/A"
    assert mask_string("12345", 4, 2) == "*****"
    masked = mask_string("1234567890", 2, 2)
    assert masked.startswith("12")
    assert masked.endswith("90")
    assert "*" in masked


def test_cli_live_safety_gate():
    """Verify `python main.py live` without `--yes` exits with code 1."""
    test_args = ["main.py", "live"]
    with patch.object(sys, "argv", test_args):
        with pytest.raises(SystemExit) as exc_info:
            main()
        assert exc_info.value.code == 1


def test_cli_check_live_invocation():
    """Verify `python main.py check-live --skip-ws` delegates to v4.app.preflight."""
    test_args = ["main.py", "check-live", "--env", "vts", "--skip-ws"]
    with patch.object(sys, "argv", test_args):
        with patch("v4.app.preflight.run_spot_preflight", return_value=True) as mock_check:
            with pytest.raises(SystemExit) as exc:
                main()
            assert exc.value.code == 0
            assert mock_check.call_count == 1
            called_args = mock_check.call_args[0][0]
            assert called_args.env == "vts"
            assert called_args.skip_ws is True


def test_v4_adapters_readiness_preflight():
    """Verify check_live_readiness.test_v4_adapters_readiness validates v4 KIS adapters & WS routing."""
    ok, details = check_live_readiness.test_v4_adapters_readiness(Settings())
    assert ok is True
    assert details["status"] == "PASS"
    assert "NXT=H0UNCNT0, KRX=H0STCNT0" in details["routing"]
