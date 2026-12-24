"""
Unit tests for Core KIS Live Trading API, Configuration, Rate Limiter, CLI & Preflight infrastructure.
"""

from __future__ import annotations

import asyncio
import sys
import threading
from unittest.mock import MagicMock, patch

import pytest

import check_live_readiness
from config.settings import KISEndpoints, Settings, switch_env
from core.auth import TokenManager
from core.krx_symbols import get_krx_name_map
from core.rate_limiter import RateLimiter, get_rate_limiter, reset_rate_limiters
from core.rest_client import KISRestClient
from main import main


def test_settings_dual_environment():
    # Test VTS endpoints
    vts_ep = KISEndpoints.create("vts")
    assert "openapivts.koreainvestment.com" in vts_ep.rest_url
    assert "ops.koreainvestment.com:31000" in vts_ep.ws_url
    assert vts_ep.tr_buy == "VTTC0012U"
    assert vts_ep.tr_sell == "VTTC0011U"
    assert vts_ep.tr_cancel == "VTTC0013U"
    assert vts_ep.tr_balance == "VTTC8434R"
    assert vts_ep.tr_ccld == "VTTC0081R"

    # Test REAL endpoints
    real_ep = KISEndpoints.create("real")
    assert "openapi.koreainvestment.com" in real_ep.rest_url
    assert "ops.koreainvestment.com:21000" in real_ep.ws_url
    assert real_ep.tr_buy == "TTTC0012U"
    assert real_ep.tr_sell == "TTTC0011U"
    assert real_ep.tr_cancel == "TTTC0013U"
    assert real_ep.tr_balance == "TTTC8434R"
    assert real_ep.tr_ccld == "TTTC0081R"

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


def test_rate_limiter_token_bucket_and_thread_safety():
    reset_rate_limiters()
    # VTS rate limiter singleton: 1.8 TPS, capacity 1.0, sliding <= 2 / 1.10s
    limiter_vts = get_rate_limiter("vts")
    assert limiter_vts is get_rate_limiter("VTS")
    assert limiter_vts.rate == pytest.approx(1.8)
    assert limiter_vts.capacity == pytest.approx(1.0)
    assert limiter_vts.min_interval_sec == pytest.approx(0.55)
    assert limiter_vts.min_post_response_sec == pytest.approx(0.35)
    assert limiter_vts.window_max_calls == 2

    # REAL rate limiter singleton: 7.0 TPS, capacity 1.0, 145ms spacing, 100ms post-response, <= 7 / 1.05s
    limiter_real = get_rate_limiter("real")
    assert limiter_real is get_rate_limiter("REAL")
    assert limiter_real is not limiter_vts
    assert limiter_real.rate == pytest.approx(7.0)
    assert limiter_real.capacity == pytest.approx(1.0)
    assert limiter_real.min_interval_sec == pytest.approx(0.145)
    assert limiter_real.min_post_response_sec == pytest.approx(0.10)
    assert limiter_real.window_max_calls == 7
    assert limiter_real.window_sec == pytest.approx(1.05)

    # Post-response spacing & sliding-window enforcement
    win_lim = RateLimiter(
        rate=100.0, capacity=10.0, min_post_response_sec=0.2, window_max_calls=2, window_sec=1.0
    )
    assert win_lim._try_acquire(1.0) == 0.0
    win_lim.record_completion()
    assert win_lim._try_acquire(1.0) > 0.1  # blocked by min_post_response_sec
    win_lim._last_complete = 0.0
    assert win_lim._try_acquire(1.0) == 0.0
    assert win_lim._try_acquire(1.0) > 0.5  # blocked by sliding window (2 calls in 1.0s)

    # Sync + async acquire and thread safety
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


def test_rest_client_order_tick_exchange_and_cancel_values():
    """Verify KRX tick rounding, VTS=KRX / REAL=SOR defaults, and cancel payload values."""
    vts_client = KISRestClient(
        cfg=Settings(env="vts"), limiter=RateLimiter(rate=100.0, capacity=10.0)
    )
    real_client = KISRestClient(
        cfg=Settings(env="real"), limiter=RateLimiter(rate=100.0, capacity=10.0)
    )
    mock_resp = MagicMock()
    mock_resp.json.return_value = {"rt_cd": "0", "msg1": "OK"}

    with (
        patch.object(vts_client.session, "post", return_value=mock_resp) as mock_vts_post,
        patch.object(real_client.session, "post", return_value=mock_resp) as mock_real_post,
        patch.object(vts_client.token_mgr, "get_access_token", return_value="tok"),
        patch.object(real_client.token_mgr, "get_access_token", return_value="tok"),
        patch("core.rest_client.get_nxt_symbols", return_value={"005930"}),
    ):
        # BUY rounds floor (15234 -> 15230), SELL rounds ceil (15234 -> 15240)
        real_client.order_cash_buy(symbol="005930", qty=10, price=15234, order_type="00")
        buy_body = mock_real_post.call_args[1]["json"]
        assert buy_body["ORD_UNPR"] == "15230"
        assert buy_body["ORD_QTY"] == "10"
        assert buy_body["PDNO"] == "005930"
        assert buy_body["EXCG_ID_DVSN_CD"] == "SOR"

        real_client.order_cash_sell(symbol="005930", qty=10, price=15234, order_type="00")
        assert mock_real_post.call_args[1]["json"]["ORD_UNPR"] == "15240"

        vts_client.order_cash_buy("005930", qty=10, price=50000)
        assert mock_vts_post.call_args[1]["json"]["EXCG_ID_DVSN_CD"] == "KRX"

        real_client.order_cancel(
            "0000002900",
            org_no="91252",
            qty=0,
            cancel_all=True,
            exchange="NXT",
            symbol="005930",
        )
        called_kwargs = mock_real_post.call_args[1]
        body = called_kwargs["json"]
        assert called_kwargs["headers"]["tr_id"] == "TTTC0013U"
        assert body["RVSE_CNCL_DVSN_CD"] == "02"
        assert body["ORGN_ODNO"] == "0000002900"
        assert body["KRX_FWDG_ORD_ORGNO"] == "91252"
        assert body["QTY_ALL_ORD_YN"] == "Y"
        assert body["EXCG_ID_DVSN_CD"] == "NXT"
        assert body["ORD_DVSN"] == "00"
        assert body["ORD_QTY"] == "0"
        assert body["ORD_UNPR"] == "0"


def test_rest_client_transient_5xx_retry_and_volume_rank_merge():
    """Verify transient 5xx retry up to 3 attempts and <100M KRW volume-rank merge without inflation."""
    client = KISRestClient(
        cfg=Settings(env="real"), limiter=RateLimiter(rate=1000.0, capacity=100.0)
    )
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

    with (
        patch.object(client.session, "get", side_effect=mock_get),
        patch("core.rest_client.time.sleep", return_value=None),
    ):
        resp = client._send_request("GET", "https://api.test/test")
        assert attempts == 3
        assert resp.status_code == 200

    vts_client = KISRestClient(
        cfg=Settings(env="vts"), limiter=RateLimiter(rate=100.0, capacity=10.0)
    )
    with patch.object(
        vts_client,
        "_fetch_volume_rank_single",
        side_effect=[
            [{"mksc_shrn_iscd": "005930", "acml_tr_pbmn": "50000000", "acml_vol": "1000"}],
            [],
        ],
    ):
        items = vts_client.get_volume_rank(market_div="UN")
        assert len(items) == 1
        assert items[0]["_tot_to"] == 50_000_000.0


def test_krx_symbols():
    with patch("core.krx_symbols.urllib.request.urlopen", side_effect=OSError("offline test")):
        name_map = get_krx_name_map()
    assert isinstance(name_map, dict)
    assert len(name_map) > 0
    assert name_map.get("005930") == "삼성전자"


def test_approval_key_in_memory_lifecycle(tmp_path):
    """
    Verifies WebSocket approval key is strictly held in memory and never written to disk,
    and invalidate_approval_key() properly forces re-acquisition.
    """
    cfg = Settings(env="vts", app_key="test_app_key", app_secret="test_app_secret")
    cfg.token_cache_dir = tmp_path / ".tokens"
    tm = TokenManager(cfg)

    with patch("core.auth.requests.post") as mock_post:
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


def test_cli_live_safety_gate_and_check_live_env_routing():
    """Verify `live` requires `--yes` and `check-live` honors `--env` while defaulting to `real`."""
    with patch.object(sys, "argv", ["main.py", "live"]):
        with pytest.raises(SystemExit) as exc_info:
            main()
        assert exc_info.value.code == 1

    with (
        patch.object(sys, "argv", ["main.py", "check-live", "--env", "vts", "--skip-ws"]),
        patch("check_live_readiness.run_preflight_checks", return_value=True) as mock_check,
        pytest.raises(SystemExit) as exc,
    ):
        main()
    assert exc.value.code == 0
    mock_check.assert_called_once_with(env_override="vts", skip_ws=True)

    with (
        patch.object(sys, "argv", ["main.py", "check-live", "--skip-ws"]),
        patch("check_live_readiness.run_preflight_checks", return_value=True) as mock_check,
        pytest.raises(SystemExit) as exc,
    ):
        main()
    assert exc.value.code == 0
    mock_check.assert_called_once_with(env_override="real", skip_ws=True)


def test_v4_adapters_readiness_preflight():
    """Verify preflight validates v4 KIS adapter WS routing and fails on missing/empty NXT set."""
    ok, details = check_live_readiness.test_v4_adapters_readiness(Settings())
    assert ok is True
    assert details["status"] == "PASS"
    assert "NXT=H0UNCNT0, KRX=H0STCNT0" in details["routing"]

    with patch("core.krx_symbols.load_nxt_symbol_set", return_value=None) as mock_load:
        ok_fail, details_fail = check_live_readiness.test_v4_adapters_readiness(Settings())
    assert ok_fail is False
    assert details_fail["status"] == "FAIL"
    mock_load.assert_called_once()
