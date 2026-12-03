"""
Unit & Integration Tests for IBKR TWS Feed & KIS Overseas Futures Live Broker Adapter.
Tests front-month rollover math, bar emission, heartbeat watchdog, KIS TR payloads,
dry-run safety, REAL emergency_kill_switch(), and NqLiveTradingRunner bar flow.
"""
from __future__ import annotations

import asyncio
from datetime import date, datetime, timezone
from types import SimpleNamespace
from zoneinfo import ZoneInfo

from v4.adapters.ibkr import IbkrFuturesFeed, compute_reconnect_delay, resolve_cme_front_month
from v4.adapters.kis_futures import (
    TR_CANCEL,
    TR_MARGIN,
    TR_ORDER,
    TR_UNPAID,
    KisFuturesLiveBrokerAdapter,
    build_order_payload,
    format_cme_price,
)
from v4.models import MinuteBar, OrderRequest, OrderSide, OrderStatus, OrderType
from v4.nq.live_runner import NqLiveTradingRunner
from v4.nq.models import NqQuadConfig


def test_cme_front_month_rollover_and_backoff():
    # Well before Dec 2026 3rd Friday (Dec 18, roll Dec 10) -> NQZ6
    sym, ym = resolve_cme_front_month("NQ", date(2026, 12, 3))
    assert sym == "NQZ6" and ym == "202612"
    # On/after roll date Dec 10, 2026 -> rolls to NQH7 (202703)
    sym2, ym2 = resolve_cme_front_month("NQ", date(2026, 12, 10))
    assert sym2 == "NQH7" and ym2 == "202703"
    # Micro MNQ prefix
    msym, _ = resolve_cme_front_month("MNQ", date(2026, 8, 1))
    assert msym == "MNQU6"

    assert compute_reconnect_delay(0) == 2.0
    assert compute_reconnect_delay(3) == 16.0
    assert compute_reconnect_delay(10) == 60.0


def test_ibkr_feed_emits_closed_bar_and_watchdog_alerts():
    alerts = []
    feed = IbkrFuturesFeed(symbol_root="NQ", heartbeat_timeout_sec=90.0, on_watchdog_alert=alerts.append)

    async def _run():
        b1 = SimpleNamespace(date="2026-12-03 09:45:00 US/Eastern", open=21000.0, high=21010.0, low=20998.0, close=21008.0, volume=1500)
        b2 = SimpleNamespace(date="2026-12-03 09:46:00 US/Eastern", open=21008.0, high=21012.0, low=21007.0, close=21011.0, volume=200)
        feed._on_ib_bar_update([b1, b2], has_new_bar=True)
        ev = await feed._queue.get()
        assert ev.bar.symbol == "NQ"
        assert ev.bar.close == 21008.0
        # Duplicate closed bar should not re-emit
        feed._on_ib_bar_update([b1, b2], has_new_bar=True)
        assert feed._queue.empty()

        # Watchdog healthy within 30s, alerts after 120s during RTH
        rth_dt = datetime(2026, 12, 3, 10, 15, tzinfo=ZoneInfo("US/Eastern"))
        now_t = feed._last_bar_wall_ts + 30.0
        assert feed.check_heartbeat(now_t, rth_dt) is True
        assert feed.check_heartbeat(feed._last_bar_wall_ts + 120.0, rth_dt) is False
        assert len(alerts) == 1

    asyncio.run(_run())


class _FakeResponse:
    def __init__(self, payload):
        self._payload = payload

    def json(self):
        return self._payload


class _FakeRestClient:
    def __init__(self):
        self.base_url = "https://openapi.koreainvestment.com:9443"
        self.calls = []

    def _get_headers(self, tr_id: str, hashkey=None):
        return {"tr_id": tr_id}

    def _send_request(self, method: str, url: str, headers=None, params=None, json=None, timeout=10):
        tr_id = (headers or {}).get("tr_id", "")
        self.calls.append((method, tr_id, url, params, json))
        if tr_id == TR_MARGIN:
            return _FakeResponse({"rt_cd": "0", "output": {"tot_evlu_amt": "50000.00"}})
        if tr_id == TR_ORDER:
            return _FakeResponse({"rt_cd": "0", "output": {"ODNO": "90001"}})
        if tr_id == TR_CANCEL:
            return _FakeResponse({"rt_cd": "0", "msg1": "CANCEL_OK"})
        if tr_id == TR_UNPAID:
            return _FakeResponse({"rt_cd": "0", "output": [
                {"ovrs_futr_fx_pdno": "MNQZ6", "ustl_qty": "3", "sll_buy_dvsn_cd": "02", "now_pric": "21050.00"}
            ]})
        return _FakeResponse({"rt_cd": "0", "output": []})


def test_kis_futures_payload_dry_run_and_real_kill_switch():
    assert format_cme_price(21000.12, "BUY") == "21000.25"
    req = OrderRequest(
        symbol="MNQZ6", side=OrderSide.BUY, order_type=OrderType.LIMIT,
        quantity=4, price=21000.12, asset_class="US_FUTURE",
    )
    payload = build_order_payload("12345678", "08", req)
    assert payload["OVRS_FUTR_FX_PDNO"] == "MNQZ6"
    assert payload["SLL_BUY_DVSN_CD"] == "02"
    assert payload["FM_LMT_PRIC"] == "21000.25"
    assert payload["PRIC_DVSN_CD"] == "1"

    async def _run():
        fake_client = _FakeRestClient()
        # 1. Dry-run never hits KIS order endpoint
        dry_broker = KisFuturesLiveBrokerAdapter(client=fake_client, dry_run=True, initial_capital=50_000.0)
        ev = await dry_broker.submit_order(OrderRequest(
            symbol="MNQZ6", side=OrderSide.BUY, order_type=OrderType.MARKET,
            quantity=5, price=21000.0, asset_class="US_FUTURE",
        ))
        assert ev.status == OrderStatus.FILLED
        assert len(fake_client.calls) == 0

        # 2. Real-mode order, pending cancel, and REAL emergency_kill_switch()
        real_broker = KisFuturesLiveBrokerAdapter(client=fake_client, dry_run=False, initial_capital=50_000.0)
        ev_lim = await real_broker.submit_order(OrderRequest(
            symbol="NQZ6", side=OrderSide.BUY, order_type=OrderType.LIMIT,
            quantity=1, price=20900.0, asset_class="US_FUTURE",
        ))
        assert ev_lim.status == OrderStatus.PENDING
        assert ev_lim.order_id == "90001"

        res_ks = await real_broker.emergency_kill_switch("TEST_KILL")
        assert "90001" in res_ks["cancelled_orders"]
        assert any("MNQZ6:SELL:3" in x for x in res_ks["flattened_positions"])
        trs = [c[1] for c in fake_client.calls]
        assert TR_ORDER in trs and TR_CANCEL in trs and TR_UNPAID in trs

        # New entries blocked after kill switch
        ev_blk = await real_broker.submit_order(OrderRequest(
            symbol="MNQZ6", side=OrderSide.BUY, order_type=OrderType.MARKET,
            quantity=1, price=21000.0, asset_class="US_FUTURE", is_entry=True,
        ))
        assert ev_blk.status == OrderStatus.REJECTED

    asyncio.run(_run())


def test_live_runner_warmup_and_bar_processing():
    async def _run():
        feed = IbkrFuturesFeed(symbol_root="NQ")
        broker = KisFuturesLiveBrokerAdapter(client=_FakeRestClient(), dry_run=True, initial_capital=50_000.0)
        runner = NqLiveTradingRunner(feed=feed, broker=broker, config=NqQuadConfig())

        # Warm up 15 bars cleanly without exceptions
        warm = [
            MinuteBar(
                symbol="NQ",
                dt=datetime(2026, 12, 3, 9, 30 + i, tzinfo=ZoneInfo("US/Eastern")),
                open=21000.0 + i, high=21002.0 + i, low=20999.0 + i, close=21001.0 + i, volume=1000,
            )
            for i in range(15)
        ]
        snap = runner.warmup_from_bars(warm)
        assert snap is not None and snap.time_str == "09:44"
        await runner.process_bar(MinuteBar(
            symbol="NQ",
            dt=datetime(2026, 12, 3, 9, 45, tzinfo=ZoneInfo("US/Eastern")),
            open=21015.0, high=21018.0, low=21014.0, close=21017.0, volume=1200,
        ))
        assert broker.latest_prices_check if hasattr(broker, "latest_prices_check") else broker._latest_prices["NQ"] == 21017.0

    asyncio.run(_run())
