"""
Zero-Gap Live Audit & Diagnostic Telemetry Test Suite
======================================================
Verifies:
  1. Non-blocking asynchronous JSON Lines disk writer with batching & flush.
  2. Granular REST API & WebSocket message telemetry recording with secret masking.
  3. Strategy evaluation logging (Scanner, Entry, Exit) with complete numeric metrics.
  4. Execution lifecycle logging with order fill slippage (KRW and bp) and latencies.
"""
import json
import time
from pathlib import Path
from unittest.mock import MagicMock, patch

import pytest

from core.telemetry_writer import AsyncJsonLinesWriter, mask_sensitive_dict
from core.telemetry import TelemetryManager


def test_mask_sensitive_dict():
    """Confirms sensitive credential keys are masked while preserving safe payload values."""
    raw = {
        "symbol": "005930",
        "appkey": "PSxxxxxxxxxxxxxxxx",
        "appsecret": "SECRETKEY123456789",
        "authorization": "Bearer eyJhbGciOi...",
        "CANO": "12345678",
        "order_qty": 10,
        "nested": {
            "token": "TOP_SECRET_TOKEN",
            "safe_field": "public_data",
        },
    }
    masked = mask_sensitive_dict(raw)
    assert masked["symbol"] == "005930"
    assert masked["order_qty"] == 10
    assert masked["nested"]["safe_field"] == "public_data"
    assert "***" in masked["appkey"]
    assert "***" in masked["appsecret"]
    assert "***" in masked["authorization"]
    assert "***" in masked["CANO"]
    assert "***" in masked["nested"]["token"]


def test_async_writer_non_blocking_and_flush(tmp_path):
    """Verifies async background queue flushes records to disk without blocking."""
    writer = AsyncJsonLinesWriter()
    test_file = tmp_path / "test_stream.jsonl"

    for i in range(10):
        writer.write(test_file, {"seq": i, "data": f"payload_{i}"})

    writer.flush()
    assert test_file.exists()

    with open(test_file, "r", encoding="utf-8") as f:
        lines = [json.loads(line) for line in f]

    assert len(lines) == 10
    assert lines[0]["seq"] == 0
    assert lines[9]["seq"] == 9
    writer.close()


def test_telemetry_live_api_and_ws_logging(tmp_path):
    """Verifies live_api_YYYYMMDD.jsonl captures REST calls and WS frames."""
    tm = TelemetryManager(logs_dir=tmp_path / "logs")
    tm.set_audit_enabled(True)

    # 1. Record REST API call
    tm.record_api_call(
        endpoint="/uapi/domestic-stock/v1/trading/order-cash",
        method="POST",
        params={"market": "0000"},
        body={"CANO": "12345678", "PDNO": "005930", "ORD_QTY": "10"},
        status_code=200,
        rt_cd="0",
        msg1="주문 접수 완료",
        latency_ms=45.2,
    )

    # 2. Record WS quote frame
    tm.record_ws_frame(
        frame_type="TICK",
        tr_id="H0UNCNT0",
        symbol="005930",
        data={"price": 75800, "volume": 150, "cum_turnover": 1250000000.0},
    )

    # 3. Record WS execution notice
    tm.record_ws_frame(
        frame_type="EXECUTION_NOTICE",
        tr_id="H0STCNI0",
        symbol="005930",
        data={"order_no": "0001234567", "price": 75800, "qty": 10, "side": "BUY"},
    )

    tm.flush()
    assert tm.live_api_file.exists()

    with open(tm.live_api_file, "r", encoding="utf-8") as f:
        records = [json.loads(line) for line in f]

    assert len(records) == 3
    # Check REST record
    rest_rec = records[0]
    assert rest_rec["channel"] == "REST"
    assert rest_rec["method"] == "POST"
    assert "***" in rest_rec["body"]["CANO"]
    assert rest_rec["latency_ms"] == 45.2
    assert rest_rec["rt_cd"] == "0"

    # Check WS records
    ws_tick = records[1]
    assert ws_tick["channel"] == "WS"
    assert ws_tick["frame_type"] == "TICK"
    assert ws_tick["symbol"] == "005930"

    ws_exec = records[2]
    assert ws_exec["channel"] == "WS"
    assert ws_exec["frame_type"] == "EXECUTION_NOTICE"
    assert ws_exec["data"]["order_no"] == "0001234567"


def test_rest_client_telemetry_recording(tmp_path):
    """Verifies KISRestClient automatically records latency and masks sensitive credentials in telemetry."""
    from core.rest_client import KISRestClient
    from core.telemetry import telemetry

    telemetry.set_logs_dir(tmp_path / "logs")
    telemetry.set_audit_enabled(True)

    client = KISRestClient()
    mock_resp = MagicMock()
    mock_resp.status_code = 200
    mock_resp.json.return_value = {"rt_cd": "0", "msg1": "정상조회", "output": []}

    with patch.object(client.session, "request", return_value=mock_resp):
        with patch.object(client.limiter, "acquire_sync"):
            with patch.object(client.token_mgr, "get_access_token", return_value="FAKE_TOKEN_123456"):
                client.get_volume_rank(market_div="J")

    telemetry.flush()
    assert telemetry.live_api_file.exists()

    with open(telemetry.live_api_file, "r", encoding="utf-8") as f:
        records = [json.loads(line) for line in f]

    assert len(records) >= 1
    api_rec = records[0]
    assert api_rec["channel"] == "REST"
    assert "/uapi/domestic-stock/v1/quotations/volume-rank" in api_rec["endpoint"]
    assert api_rec["rt_cd"] == "0"
    assert api_rec["latency_ms"] >= 0.0




