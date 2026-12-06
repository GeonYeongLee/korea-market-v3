"""
Unit & Integration Tests for IBKR TWS Feed & KIS Overseas Futures Live Broker Adapter.
Tests front-month rollover math, bar emission, heartbeat watchdog, KIS TR payloads,
dry-run safety, REAL emergency_kill_switch(), and NqLiveTradingRunner bar flow.
"""
from __future__ import annotations

import asyncio
import json
import logging
from datetime import date, datetime, timezone
from types import SimpleNamespace
from zoneinfo import ZoneInfo

from v4.adapters.ibkr import IbkrFuturesFeed, compute_reconnect_delay, resolve_cme_front_month, resolve_kis_cme_symbol
from v4.adapters.ibkr.feed import _bar_to_minute_bar
from v4.adapters.kis_futures import (
    TR_CANCEL,
    TR_DAILY_FILLS,
    TR_DAILY_ORDERS,
    TR_MARGIN,
    TR_ORDER,
    TR_UNPAID,
    KisFuturesLiveBrokerAdapter,
    build_order_payload,
    format_cme_price,
)
from v4.audit_sink import JsonlAuditSink
from v4.models import MinuteBar, OrderRequest, OrderSide, OrderStatus, OrderType
from v4.nq.live_runner import NqLiveTradingRunner, configure_nq_live_logging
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
        self._market_fills = []

    def _get_headers(self, tr_id: str, hashkey=None):
        return {"tr_id": tr_id}

    def _send_request(self, method: str, url: str, headers=None, params=None, json=None, timeout=10):
        tr_id = (headers or {}).get("tr_id", "")
        self.calls.append((method, tr_id, url, params, json))
        if tr_id == TR_MARGIN:
            return _FakeResponse({"rt_cd": "0", "output": {"tot_evlu_amt": "50000.00"}})
        if tr_id == TR_ORDER:
            payload = json or {}
            if payload.get("PRIC_DVSN_CD") == "2":
                self._market_fills.append({
                    "ODNO": "90001",
                    "CCLD_PRIC": "21050.00",
                    "CCLD_QTY": str(payload.get("FM_ORD_QTY") or "3"),
                })
            return _FakeResponse({"rt_cd": "0", "output": {"ODNO": "90001"}})
        if tr_id == TR_CANCEL:
            return _FakeResponse({"rt_cd": "0", "msg1": "CANCEL_OK"})
        if tr_id == TR_UNPAID:
            return _FakeResponse({"rt_cd": "0", "output": [
                {"ovrs_futr_fx_pdno": "MNQZ6", "ustl_qty": "3", "sll_buy_dvsn_cd": "02", "now_pric": "21050.00"}
            ]})
        if tr_id == TR_DAILY_FILLS:
            return _FakeResponse({"rt_cd": "0", "output": list(self._market_fills)})
        return _FakeResponse({"rt_cd": "0", "output": []})


def test_kis_futures_payload_dry_run_and_real_kill_switch():
    assert format_cme_price(21000.12, "BUY") == "21000.25"
    kis_nq, _ = resolve_kis_cme_symbol("NQ", date(2026, 12, 3))
    kis_mnq, _ = resolve_kis_cme_symbol("MNQ", date(2026, 12, 3))
    assert kis_nq == "NQZ26" and kis_mnq == "MNQZ26"

    req = OrderRequest(
        symbol="MNQZ26", side=OrderSide.BUY, order_type=OrderType.LIMIT,
        quantity=4, price=21000.12, asset_class="US_FUTURE",
    )
    payload = build_order_payload("12345678", "08", req)
    assert payload["OVRS_FUTR_FX_PDNO"] == "MNQZ26"
    assert payload["SLL_BUY_DVSN_CD"] == "02"
    assert payload["FM_LIMIT_ORD_PRIC"] == "21000.25"
    assert payload["FM_HDGE_ORD_SCRN_YN"] == "N"
    assert payload["CPLX_ORD_DVSN_CD"] == "0"
    assert payload["CCLD_CNDT_CD"] == "6"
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


def test_ibkr_dst_summer_winter_and_epoch_conversion():
    kst = ZoneInfo("Asia/Seoul")
    et = ZoneInfo("US/Eastern")

    # 1. Summer DST (EDT = UTC-4): 13:30 UTC == 09:30 EDT == 22:30 KST
    summer_utc = datetime(2026, 7, 15, 13, 30, tzinfo=timezone.utc)
    summer_bar = _bar_to_minute_bar("NQ", SimpleNamespace(date=summer_utc, open=1, high=2, low=0.5, close=1.5, volume=10))
    assert summer_bar.dt.astimezone(et).hour == 9 and summer_bar.dt.astimezone(et).minute == 30
    assert summer_bar.dt.astimezone(kst).hour == 22 and summer_bar.dt.astimezone(kst).minute == 30

    # Summer KST input -> 09:30 EDT
    summer_kst = datetime(2026, 7, 15, 22, 30, tzinfo=kst)
    summer_from_kst = _bar_to_minute_bar("NQ", SimpleNamespace(date=summer_kst, open=1, high=2, low=0.5, close=1.5, volume=10))
    assert summer_from_kst.dt.hour == 9 and summer_from_kst.dt.minute == 30

    # Summer Unix epoch seconds (formatDate=2 integer & string)
    summer_epoch = int(summer_utc.timestamp())
    for raw in (summer_epoch, str(summer_epoch)):
        b = _bar_to_minute_bar("NQ", SimpleNamespace(date=raw, open=1, high=2, low=0.5, close=1.5, volume=10))
        assert b.dt.hour == 9 and b.dt.minute == 30

    # 2. Winter Standard Time (EST = UTC-5): 14:30 UTC == 09:30 EST == 23:30 KST
    winter_utc = datetime(2026, 12, 3, 14, 30, tzinfo=timezone.utc)
    winter_bar = _bar_to_minute_bar("NQ", SimpleNamespace(date=winter_utc, open=1, high=2, low=0.5, close=1.5, volume=10))
    assert winter_bar.dt.astimezone(et).hour == 9 and winter_bar.dt.astimezone(et).minute == 30
    assert winter_bar.dt.astimezone(kst).hour == 23 and winter_bar.dt.astimezone(kst).minute == 30

    # Winter KST input -> 09:30 EST
    winter_kst = datetime(2026, 12, 3, 23, 30, tzinfo=kst)
    winter_from_kst = _bar_to_minute_bar("NQ", SimpleNamespace(date=winter_kst, open=1, high=2, low=0.5, close=1.5, volume=10))
    assert winter_from_kst.dt.hour == 9 and winter_from_kst.dt.minute == 30

    # Winter Unix epoch seconds
    winter_epoch = int(winter_utc.timestamp())
    b_win_ep = _bar_to_minute_bar("NQ", SimpleNamespace(date=winter_epoch, open=1, high=2, low=0.5, close=1.5, volume=10))
    assert b_win_ep.dt.hour == 9 and b_win_ep.dt.minute == 30

    # 3. Verify fetch_warmup_bars requests formatDate=2 (UTC)
    recorded_kwargs = {}

    class _FakeIB:
        async def connectAsync(self, *args, **kwargs):
            return None

        def reqMarketDataType(self, *args, **kwargs):
            return None

        async def qualifyContractsAsync(self, *args, **kwargs):
            return []

        async def reqHistoricalDataAsync(self, contract, **kwargs):
            recorded_kwargs.update(kwargs)
            return [SimpleNamespace(date=winter_utc, open=21000, high=21001, low=20999, close=21000, volume=100)]

    async def _run_warmup():
        feed = IbkrFuturesFeed(symbol_root="NQ", ib_factory=_FakeIB)
        feed._build_contract = lambda ym: SimpleNamespace(localSymbol="NQZ6")
        await feed.start()
        bars = await feed.fetch_warmup_bars("1 D")
        assert recorded_kwargs["formatDate"] == 2
        assert len(bars) == 1
        assert bars[0].dt.hour == 9 and bars[0].dt.minute == 30

    asyncio.run(_run_warmup())


def test_ibkr_heartbeat_watchdog_handles_kst_input():
    alerts = []
    feed = IbkrFuturesFeed(symbol_root="NQ", heartbeat_timeout_sec=90.0, on_watchdog_alert=alerts.append)
    feed._last_bar_wall_ts = 1000.0
    kst = ZoneInfo("Asia/Seoul")

    # 2026-12-03 23:45 KST == 09:45 EST (active RTH) -> gap 120s MUST trigger alert
    kst_rth = datetime(2026, 12, 3, 23, 45, tzinfo=kst)
    assert feed.check_heartbeat(1120.0, kst_rth) is False
    assert len(alerts) == 1

    # 2026-12-03 10:30 KST == 2026-12-02 20:30 EST (outside RTH) -> gap 120s MUST NOT false-alert
    kst_outside = datetime(2026, 12, 3, 10, 30, tzinfo=kst)
    assert feed.check_heartbeat(1120.0, kst_outside) is True
    assert len(alerts) == 1


def test_live_runner_logging_and_audit_events(tmp_path):
    root_logger = logging.getLogger()
    before_handlers = list(root_logger.handlers)
    audit_path = tmp_path / "nq_audit.jsonl"
    log_path = configure_nq_live_logging(tmp_path)
    try:
        async def _run():
            feed = IbkrFuturesFeed(symbol_root="NQ")
            broker = KisFuturesLiveBrokerAdapter(client=_FakeRestClient(), dry_run=True, initial_capital=50_000.0)
            sink = JsonlAuditSink(audit_path)
            runner = NqLiveTradingRunner(feed=feed, broker=broker, config=NqQuadConfig(), audit_sink=sink)

            warm = [
                MinuteBar(
                    symbol="NQ",
                    dt=datetime(2026, 12, 3, 9, 30 + i, tzinfo=ZoneInfo("US/Eastern")),
                    open=21000.0 + i, high=21002.0 + i, low=20999.0 + i, close=21001.0 + i, volume=1000,
                )
                for i in range(15)
            ]
            runner.warmup_from_bars(warm)
            await runner.process_bar(MinuteBar(
                symbol="NQ",
                dt=datetime(2026, 12, 3, 9, 45, tzinfo=ZoneInfo("US/Eastern")),
                open=21015.0, high=21018.0, low=21014.0, close=21017.0, volume=1200,
            ))
            sink.close()

        asyncio.run(_run())
        assert log_path.exists()
        log_text = log_path.read_text(encoding="utf-8")
        assert "NQ Warmup complete" in log_text
        assert "NQ Bar 2026-12-03" in log_text

        records = [json.loads(line) for line in audit_path.read_text(encoding="utf-8").splitlines() if line.strip()]
        events = [r["event"] for r in records]
        assert "NQ_WARMUP" in events
        assert "NQ_BAR" in events
        bar_rec = next(r for r in records if r["event"] == "NQ_BAR")
        assert "et_time" in bar_rec and "kst_time" in bar_rec
    finally:
        for h in list(root_logger.handlers):
            if h not in before_handlers:
                root_logger.removeHandler(h)
                try:
                    h.close()
                except Exception:
                    pass


def test_live_runner_entry_rejection_and_partial_fill(tmp_path):
    from v4.nq.strategies.base import EngineSignal
    from v4.position_store import JsonPositionStore

    class _RejectAllBroker(KisFuturesLiveBrokerAdapter):
        async def submit_order(self, req: OrderRequest):
            from v4.adapters._broker_common import make_reject_event
            return make_reject_event(req, req.created_at or datetime.now(timezone.utc), "MARGIN_SHORT")

    async def _run():
        et = ZoneInfo("US/Eastern")
        bar_dt = datetime(2026, 12, 3, 15, 55, tzinfo=et)
        feed = IbkrFuturesFeed(symbol_root="NQ")
        brk_rej = _RejectAllBroker(client=_FakeRestClient(), dry_run=True, initial_capital=50_000.0)
        runner_rej = NqLiveTradingRunner(feed=feed, broker=brk_rej, config=NqQuadConfig.from_profile("dual_core"))
        # Force E4_ON signal by stubbing strategy.evaluate_bar
        sig = EngineSignal("E4_ON", 1, 20.0, 40.0, 1100, "08:25", True, None, 1.0, 1250.0, 12)
        runner_rej.strategy.evaluate_bar = lambda *a, **kw: sig
        await runner_rej.process_bar(MinuteBar("NQ", bar_dt, 21000.0, 21002.0, 20999.0, 21001.0, 500))
        assert runner_rej._active_trade is None
        assert runner_rej._daily_counts.get("E4_ON", 0) == 0

        # Partial fill: reject NQZ6 MARKET, fill MNQZ6 MARKET + STOP pending
        brk_part = KisFuturesLiveBrokerAdapter(client=_FakeRestClient(), dry_run=True, initial_capital=50_000.0)
        orig_submit = brk_part.submit_order

        async def _partial_submit(req: OrderRequest):
            if req.symbol.startswith("NQ") and not req.symbol.startswith("MNQ") and req.is_entry:
                from v4.adapters._broker_common import make_reject_event
                return make_reject_event(req, req.created_at or datetime.now(timezone.utc), "NQ_MARGIN_FAIL")
            return await orig_submit(req)

        brk_part.submit_order = _partial_submit
        pos_store = JsonPositionStore(tmp_path / "partial_ledger.json")
        runner_part = NqLiveTradingRunner(
            feed=feed, broker=brk_part, config=NqQuadConfig.from_profile("dual_core"), position_store=pos_store
        )
        # Force risk=1250, sl=5pt -> 1 NQ + 5 MNQ (or capped 12 MNQ -> 1 NQ + 2 MNQ)
        sig_split = EngineSignal("E4_ON", 1, 5.0, 10.0, 1100, "08:25", True, None, 1.0, 1250.0, 12)
        runner_part.strategy.evaluate_bar = lambda *a, **kw: sig_split
        await runner_part.process_bar(MinuteBar("NQ", bar_dt, 21000.0, 21002.0, 20999.0, 21000.0, 500))
        tr = runner_part._active_trade
        assert tr is not None
        assert tr.nq_qty == 0 and tr.mnq_qty > 0
        # Dry-run single slippage on entry: 21000.0 + 0.25 = 21000.25
        assert tr.entry_price == 21000.25
        assert tr.mnq_symbol in tr.stop_order_ids
        assert tr.nq_symbol not in tr.stop_order_ids

    asyncio.run(_run())


def test_live_runner_exit_failure_retains_position_and_escalates_kill_switch():
    from v4.nq.strategies.base import EngineSignal

    async def _run():
        et = ZoneInfo("US/Eastern")
        feed = IbkrFuturesFeed(symbol_root="NQ")
        broker = KisFuturesLiveBrokerAdapter(client=_FakeRestClient(), dry_run=True, initial_capital=50_000.0)
        killed_reasons = []
        orig_ks = broker.emergency_kill_switch

        async def _spy_ks(reason: str = ""):
            killed_reasons.append(reason)
            return await orig_ks(reason)

        broker.emergency_kill_switch = _spy_ks
        runner = NqLiveTradingRunner(feed=feed, broker=broker, config=NqQuadConfig.from_profile("dual_core"))

        sig = EngineSignal("E1_ORB", 1, 10.0, 20.0, 120, "14:50", False, 50, 0.55, 1100.0, 15)
        runner.strategy.evaluate_bar = lambda *a, **kw: sig
        await runner.process_bar(MinuteBar("NQ", datetime(2026, 12, 3, 9, 45, tzinfo=et), 21000.0, 21005.0, 20999.0, 21004.0, 800))
        assert runner._active_trade is not None

        # Monkeypatch submit_order to reject EXIT_CLOSE reduce_only MARKET orders
        orig_sub = broker.submit_order

        async def _reject_exits(req: OrderRequest):
            if req.reduce_only and req.order_type == OrderType.MARKET and "CONSECUTIVE_EXIT_FAILURE" not in req.tag:
                from v4.adapters._broker_common import make_reject_event
                return make_reject_event(req, datetime.now(et), "EXIT_ERR")
            return await orig_sub(req)

        broker.submit_order = _reject_exits

        # 1st failed exit: trade MUST remain active, exit_fail_count == 1
        await runner.process_bar(MinuteBar("NQ", datetime(2026, 12, 3, 14, 51, tzinfo=et), 21005.0, 21006.0, 21004.0, 21005.0, 400))
        assert runner._active_trade is not None
        assert runner._active_trade.exit_fail_count == 1
        assert len(killed_reasons) == 0

        # 2nd failed exit: MUST escalate to emergency_kill_switch
        await runner.process_bar(MinuteBar("NQ", datetime(2026, 12, 3, 14, 52, tzinfo=et), 21005.0, 21006.0, 21004.0, 21005.0, 400))
        assert len(killed_reasons) == 1
        assert "CONSECUTIVE_EXIT_FAILURE" in killed_reasons[0]

    asyncio.run(_run())


def test_live_runner_startup_crash_recovery_and_external_block(tmp_path):
    from v4.nq.strategies.base import EngineSignal
    from v4.position_store import JsonPositionStore

    async def _run():
        et = ZoneInfo("US/Eastern")
        pos_path = tmp_path / "nq_ledger.json"
        store = JsonPositionStore(pos_path)
        feed = IbkrFuturesFeed(symbol_root="NQ")

        # 1. Enter E4_ON on first runner instance
        brk1 = KisFuturesLiveBrokerAdapter(client=_FakeRestClient(), dry_run=True, initial_capital=50_000.0)
        r1 = NqLiveTradingRunner(feed=feed, broker=brk1, config=NqQuadConfig.from_profile("dual_core"), position_store=store)
        sig = EngineSignal("E4_ON", 1, 20.0, 40.0, 1100, "08:25", True, None, 1.0, 1250.0, 12)
        r1.strategy.evaluate_bar = lambda *a, **kw: sig
        await r1.process_bar(MinuteBar("NQ", datetime(2026, 12, 3, 15, 55, tzinfo=et), 21000.0, 21002.0, 20999.0, 21000.0, 500))
        assert r1._active_trade is not None
        saved_ep = r1._active_trade.entry_price

        # 2. Simulate restart on second runner instance -> reconcile_startup_state restores _active_trade
        brk2 = KisFuturesLiveBrokerAdapter(client=_FakeRestClient(), dry_run=True, initial_capital=50_000.0)
        r2 = NqLiveTradingRunner(feed=feed, broker=brk2, config=NqQuadConfig.from_profile("dual_core"), position_store=store)
        r2.reconcile_startup_state()
        assert r2._active_trade is not None
        assert r2._active_trade.signal.engine == "E4_ON"
        assert r2._active_trade.entry_price == saved_ep
        assert r2._external_position_block is False

        # 3. External unmanaged position (real mode OTFM3120R returns MNQZ6 without ledger metadata) -> blocks new entries
        fake_real = _FakeRestClient()
        brk3 = KisFuturesLiveBrokerAdapter(client=fake_real, dry_run=False, initial_capital=50_000.0)
        r3 = NqLiveTradingRunner(
            feed=feed, broker=brk3, config=NqQuadConfig.from_profile("dual_core"),
            position_store=JsonPositionStore(tmp_path / "empty_ledger.json"),
        )
        r3.reconcile_startup_state()
        assert r3._external_position_block is True

    asyncio.run(_run())


def test_broker_mtm_cme_root_no_post_retry_audit_flush_and_backfill(tmp_path):
    from unittest.mock import MagicMock, patch
    from config.settings import Settings
    from core.rate_limiter import RateLimiter
    from core.rest_client import KISRestClient

    # 1. NQ bar MTM updates MNQZ6 position price
    brk = KisFuturesLiveBrokerAdapter(client=_FakeRestClient(), dry_run=True, initial_capital=50_000.0)

    async def _run():
        et = ZoneInfo("US/Eastern")
        await brk.submit_order(OrderRequest(
            symbol="MNQZ6", side=OrderSide.BUY, order_type=OrderType.MARKET,
            quantity=2, price=21000.0, asset_class="US_FUTURE",
        ))
        brk.on_bar(MinuteBar("NQ", datetime(2026, 12, 3, 9, 46, tzinfo=et), 21000.0, 21055.0, 20998.0, 21050.0, 300))
        assert brk.get_position("MNQZ6").current_price == 21050.0
        assert brk.get_balance().total_equity > 50_000.0

        # Check 2-day STRT_DT < END_DT window in inquire_daily_orders
        fake_c = _FakeRestClient()
        brk_c = KisFuturesLiveBrokerAdapter(client=fake_c, dry_run=False, initial_capital=50_000.0)
        brk_c.inquire_daily_orders(open_only=True)
        _, _, _, params, _ = fake_c.calls[-1]
        assert params["STRT_DT"] < params["END_DT"]

    asyncio.run(_run())

    # 2. KISRestClient POST allow_retry=False only attempts once even on 504
    client = KISRestClient(cfg=Settings(), limiter=RateLimiter(rate=100.0, capacity=10.0))
    with patch.object(client.session, "post") as mock_post:
        r504 = MagicMock()
        r504.status_code = 504
        r504.json.return_value = {}
        mock_post.return_value = r504
        client._send_request("POST", "https://example.test/order", json={"x": 1}, allow_retry=False)
        assert mock_post.call_count == 1

    # 3. JsonlAuditSink flushes NQ_* events immediately before close()
    ap = tmp_path / "flush_nq.jsonl"
    sink = JsonlAuditSink(ap)
    sink.emit("NQ_ORDER", datetime.now(timezone.utc), symbol="MNQZ6", qty=2)
    assert "NQ_ORDER" in ap.read_text(encoding="utf-8")
    sink.close()

    # 4. IBKR reconnect backfill emits missed closed bars without duplicating last bar
    async def _run_backfill():
        feed = IbkrFuturesFeed(symbol_root="NQ")
        b1 = SimpleNamespace(date=datetime(2026, 12, 3, 14, 45, tzinfo=timezone.utc), open=1, high=2, low=1, close=1.5, volume=10)
        b2 = SimpleNamespace(date=datetime(2026, 12, 3, 14, 46, tzinfo=timezone.utc), open=2, high=3, low=2, close=2.5, volume=10)
        b3 = SimpleNamespace(date=datetime(2026, 12, 3, 14, 47, tzinfo=timezone.utc), open=3, high=4, low=3, close=3.5, volume=10)
        b_cur = SimpleNamespace(date=datetime(2026, 12, 3, 14, 48, tzinfo=timezone.utc), open=4, high=5, low=4, close=4.5, volume=10)
        feed._emit_closed_bar(b1)
        count = feed._backfill_stream_bars([b1, b2, b3, b_cur])
        assert count == 2
        e1 = await feed._queue.get()
        e2 = await feed._queue.get()
        e3 = await feed._queue.get()
        assert e1.bar.dt.minute == 45 and e2.bar.dt.minute == 46 and e3.bar.dt.minute == 47
        assert feed._queue.empty()

    asyncio.run(_run_backfill())


def test_round2_kill_switch_no_double_flatten_and_sync_ord_dt_and_ioc_reject():
    class _SpyClient(_FakeRestClient):
        def __init__(self):
            super().__init__()
            self.fill_rows = []
            self.daily_order_rows = []
            self.unpaid_rows = [
                {"ovrs_futr_fx_pdno": "MNQZ6", "ustl_qty": "3", "sll_buy_dvsn_cd": "02", "now_pric": "21050.00"},
                {"ovrs_futr_fx_pdno": "BADSYM", "ustl_qty": "1", "sll_buy_dvsn_cd": "99", "now_pric": "100.0"},
            ]

        def _send_request(self, method: str, url: str, headers=None, params=None, json=None, timeout=10):
            tr_id = (headers or {}).get("tr_id", "")
            self.calls.append((method, tr_id, url, params, json))
            if tr_id == TR_MARGIN:
                return _FakeResponse({"rt_cd": "0", "output": {"tot_evlu_amt": "50000.00"}})
            if tr_id == TR_ORDER:
                return _FakeResponse({"rt_cd": "0", "output": {"ODNO": "90077"}})
            if tr_id == TR_CANCEL:
                return _FakeResponse({"rt_cd": "0", "msg1": "CANCEL_OK"})
            if tr_id == TR_UNPAID:
                return _FakeResponse({"rt_cd": "0", "output": self.unpaid_rows})
            if tr_id == TR_DAILY_ORDERS:
                return _FakeResponse({"rt_cd": "0", "output": self.daily_order_rows})
            if tr_id == TR_DAILY_FILLS:
                return _FakeResponse({"rt_cd": "0", "output": self.fill_rows})
            return _FakeResponse({"rt_cd": "0", "output": []})

    async def _run():
        # 1. Kill switch does NOT double-flatten local symbol even if OTFM3120R still shows it; skips invalid side "99"
        c1 = _SpyClient()
        c1.fill_rows = [{"ODNO": "90077", "CCLD_PRIC": "21050.00", "CCLD_QTY": "3"}]
        brk = KisFuturesLiveBrokerAdapter(client=c1, dry_run=False, initial_capital=50_000.0)
        brk._fill_poll_delay_sec = 0.0
        # Pre-seed local position MNQZ6 qty=3 LONG + fill for entry
        from v4.models import Position
        brk._positions["MNQZ6"] = Position(
            symbol="MNQZ6", quantity=3, avg_price=21000.0, current_price=21050.0,
            contract_multiplier=2.0, direction=1, asset_class="US_FUTURE", venue="CME",
        )
        res = await brk.emergency_kill_switch("NO_DOUBLE")
        mnq_flats = [x for x in res["flattened_positions"] if "MNQZ6" in x]
        assert len(mnq_flats) == 1
        assert not any("BADSYM" in x for x in res["flattened_positions"])

        # 2. sync_open_orders preserves ORD_DT for KST-midnight cross-day cancel
        c1.daily_order_rows = [
            {"ODNO": "55511", "OVRS_FUTR_FX_PDNO": "MNQZ6", "SLL_BUY_DVSN_CD": "01", "NCCS_QTY": "2", "ORD_DT": "20261202"}
        ]
        await brk.sync_open_orders()
        assert brk._order_dates["55511"] == "20261202"
        await brk.cancel_order("55511", symbol="MNQZ6", qty=2)
        cancel_call = [c for c in c1.calls if c[1] == TR_CANCEL][-1]
        assert cancel_call[4]["ORGN_ORD_DT"] == "20261202"

        # 3. Real MARKET order where OTFM3116R has no fill and OTFM3122R shows IOC killed (0/0) -> REJECTED
        c2 = _SpyClient()
        c2.daily_order_rows = [{"ODNO": "90077", "TOT_CCLD_QTY": "0", "NCCS_QTY": "0"}]
        brk2 = KisFuturesLiveBrokerAdapter(client=c2, dry_run=False, initial_capital=50_000.0)

        class _FastClock(type(brk2.clock)):
            async def sleep(self, seconds: float) -> None:
                return None

        brk2.clock = _FastClock()
        ev = await brk2.submit_order(OrderRequest(
            symbol="MNQZ6", side=OrderSide.BUY, order_type=OrderType.MARKET,
            quantity=2, price=21000.0, asset_class="US_FUTURE",
        ))
        assert ev.status == OrderStatus.REJECTED
        assert "IOC_UNFILLED" in ev.message

    asyncio.run(_run())


def test_round2_exch_stop_pnl_daily_state_persistence_and_overnight_rearm(tmp_path):
    from v4.nq.strategies.base import EngineSignal
    from v4.position_store import JsonPositionStore

    class _ExchStopClient(_FakeRestClient):
        def __init__(self):
            super().__init__()
            self.unpaid_payload = {"rt_cd": "0", "output": []}
            self.fill_rows = []
            self.order_seq = 80000

        def _send_request(self, method: str, url: str, headers=None, params=None, json=None, timeout=10):
            tr_id = (headers or {}).get("tr_id", "")
            self.calls.append((method, tr_id, url, params, json))
            if tr_id == TR_ORDER:
                self.order_seq += 1
                return _FakeResponse({"rt_cd": "0", "output": {"ODNO": str(self.order_seq)}})
            if tr_id == TR_CANCEL:
                return _FakeResponse({"rt_cd": "0", "msg1": "OK"})
            if tr_id == TR_UNPAID:
                return _FakeResponse(self.unpaid_payload)
            if tr_id == TR_DAILY_FILLS:
                return _FakeResponse({"rt_cd": "0", "output": self.fill_rows})
            return _FakeResponse({"rt_cd": "0", "output": []})

    async def _run():
        et = ZoneInfo("US/Eastern")
        c = _ExchStopClient()
        c.fill_rows = [{"ODNO": "80001", "FM_CCLD_PRIC": "21000.00", "FM_CCLD_QTY": "4"}]
        store = JsonPositionStore(tmp_path / "nq_positions_ledger.json")
        brk = KisFuturesLiveBrokerAdapter(client=c, dry_run=False, initial_capital=50_000.0)

        class _FastClock(type(brk.clock)):
            async def sleep(self, seconds: float) -> None:
                return None

        brk.clock = _FastClock()
        sink = JsonlAuditSink(tmp_path / "r2_audit.jsonl")
        runner = NqLiveTradingRunner(
            feed=IbkrFuturesFeed(symbol_root="NQ"),
            broker=brk,
            config=NqQuadConfig.from_profile("dual_core"),
            audit_sink=sink,
            position_store=store,
        )
        # Enter E1_ORB LONG 4 MNQ @ 21000 (risk=4*sl, e.g. sl=10pt -> ~4-15 MNQ)
        sig = EngineSignal("E1_ORB", 1, 10.0, 20.0, 120, "14:50", False, 50, 0.55, 1100.0, 4)
        runner.strategy.evaluate_bar = lambda *a, **kw: sig
        await runner.process_bar(MinuteBar("NQ", datetime(2026, 12, 3, 9, 45, tzinfo=et), 20998.0, 21001.0, 20997.0, 21000.0, 900))
        assert runner._active_trade is not None
        stop_oid = runner._active_trade.stop_order_ids[runner.mnq_symbol]

        # Simulate exchange STOP (stop_oid) filled at 20990.00 (-10pt * 4 * $2 = -$80 gross - $4.96 comm = -$84.96)
        c.fill_rows.append({"ODNO": stop_oid, "FM_CCLD_PRIC": "20990.00", "FM_CCLD_QTY": "4"})
        c.unpaid_payload = {"rt_cd": "0", "output": []}
        await runner.process_bar(MinuteBar("NQ", datetime(2026, 12, 3, 9, 46, tzinfo=et), 20995.0, 20996.0, 20988.0, 20991.0, 500))
        assert runner._active_trade is None
        assert runner._daily_pnl < -80.0
        assert runner._daily_counts["E1_ORB"] == 1

        # Restart fresh runner on same cme_date -> daily_counts and daily_pnl MUST be restored!
        brk2 = KisFuturesLiveBrokerAdapter(client=c, dry_run=False, initial_capital=50_000.0)
        brk2.clock = _FastClock()
        runner2 = NqLiveTradingRunner(
            feed=IbkrFuturesFeed(symbol_root="NQ"),
            broker=brk2,
            config=NqQuadConfig.from_profile("dual_core"),
            position_store=store,
        )
        runner2._cur_cme_date = "2026-12-03"
        runner2.reconcile_startup_state()
        assert runner2._daily_counts.get("E1_ORB") == 1
        assert runner2._daily_pnl < -80.0

        # Test uncancellable protective stop aborts MARKET exit
        brk3 = KisFuturesLiveBrokerAdapter(client=_FakeRestClient(), dry_run=True, initial_capital=50_000.0)
        runner3 = NqLiveTradingRunner(feed=IbkrFuturesFeed(symbol_root="NQ"), broker=brk3, config=NqQuadConfig.from_profile("dual_core"))
        sig_on = EngineSignal("E4_ON", 1, 20.0, 40.0, 1100, "08:25", True, None, 1.0, 1250.0, 4)
        runner3.strategy.evaluate_bar = lambda *a, **kw: sig_on
        await runner3.process_bar(MinuteBar("NQ", datetime(2026, 12, 3, 15, 55, tzinfo=et), 21000.0, 21001.0, 20999.0, 21000.0, 500))
        assert runner3._active_trade is not None

        # Simulate DAY stop expiry at 18:00 ET rollover: clear pending stops so 18:00 ET bar re-arms protective STOP
        brk3._pending_orders.clear()
        await runner3.process_bar(MinuteBar("NQ", datetime(2026, 12, 3, 18, 0, tzinfo=et), 21002.0, 21004.0, 21001.0, 21003.0, 300))
        assert len(brk3.get_pending_orders()) >= 1
        assert runner3._daily_pnl == 0.0

        # Morning exit on Dec 4 (entry_cme_date="2026-12-03" != _cur_cme_date="2026-12-04") must NOT pollute Dec 4 _daily_pnl
        await runner3.process_bar(MinuteBar("NQ", datetime(2026, 12, 4, 8, 25, tzinfo=et), 21010.0, 21012.0, 21008.0, 21011.0, 400))
        assert runner3._active_trade is None
        assert runner3._daily_pnl == 0.0

        sink.close()

    asyncio.run(_run())


def test_round2_ibkr_rollover_requests_stream_restart_and_stop():
    class _RollIB:
        def __init__(self):
            self.qualified = []

        async def qualifyContractsAsync(self, c):
            self.qualified.append(c)

    async def _run():
        feed = IbkrFuturesFeed(symbol_root="NQ")
        feed._ib = _RollIB()
        feed._build_contract = lambda ym: SimpleNamespace(lastTradeDateOrContractMonth=ym, localSymbol="NQH7")
        feed._contract = SimpleNamespace(lastTradeDateOrContractMonth="202612", localSymbol="NQZ6")
        feed._running = True
        rolled = await feed.refresh_contract_if_rolled(as_of=date(2026, 12, 10))
        assert rolled is True
        assert feed._rollover_requested is True
        feed.request_stop()
        assert feed._running is False

    asyncio.run(_run())


def test_round3_error_preserving_reconcile_multifill_unverified_reject_deferred_rollover_and_intraday_stop_rearm(tmp_path):
    from v4.nq.strategies.base import EngineSignal
    from v4.position_store import JsonPositionStore

    class _ErrClient(_FakeRestClient):
        def __init__(self):
            super().__init__()
            self.fail_unpaid = False
            self.fail_daily_orders = False
            self.fail_cancel = False
            self.fill_rows = []
            self.daily_order_rows = []
            self.order_seq = 91000

        def _send_request(self, method: str, url: str, headers=None, params=None, json=None, timeout=10):
            tr_id = (headers or {}).get("tr_id", "")
            self.calls.append((method, tr_id, url, params, json))
            if tr_id == TR_UNPAID and self.fail_unpaid:
                return _FakeResponse({"rt_cd": "1", "msg1": "TRANSIENT_UNPAID_ERR"})
            if tr_id == TR_DAILY_ORDERS and self.fail_daily_orders:
                return _FakeResponse({"rt_cd": "1", "msg1": "TRANSIENT_ORD_ERR"})
            if tr_id == TR_CANCEL and self.fail_cancel:
                return _FakeResponse({"rt_cd": "1", "msg1": "CANCEL_FAIL"})
            if tr_id == TR_ORDER:
                self.order_seq += 1
                return _FakeResponse({"rt_cd": "0", "output": {"ODNO": str(self.order_seq)}})
            if tr_id == TR_CANCEL:
                return _FakeResponse({"rt_cd": "0", "msg1": "OK"})
            if tr_id == TR_UNPAID:
                return _FakeResponse({"rt_cd": "0", "output": []})
            if tr_id == TR_DAILY_ORDERS:
                return _FakeResponse({"rt_cd": "0", "output": self.daily_order_rows})
            if tr_id == TR_DAILY_FILLS:
                return _FakeResponse({"rt_cd": "0", "output": self.fill_rows})
            return _FakeResponse({"rt_cd": "0", "output": []})

    async def _run():
        et = ZoneInfo("US/Eastern")
        # 1. Multi-tranche partial fill aggregation on OTFM3116R
        c = _ErrClient()
        c.fill_rows = [
            {"ODNO": "91001", "FM_CCLD_PRIC": "21000.00", "FM_CCLD_QTY": "4"},
            {"ODNO": "91001", "FM_CCLD_PRIC": "21001.00", "FM_CCLD_QTY": "8"},
        ]
        brk = KisFuturesLiveBrokerAdapter(client=c, dry_run=False, initial_capital=50_000.0)

        class _FastClock(type(brk.clock)):
            async def sleep(self, seconds: float) -> None:
                return None

        brk.clock = _FastClock()
        ev_agg = await brk.submit_order(OrderRequest(
            symbol="MNQZ26", side=OrderSide.BUY, order_type=OrderType.MARKET,
            quantity=12, price=21000.0, asset_class="US_FUTURE",
        ))
        assert ev_agg.status == OrderStatus.FILLED
        assert ev_agg.filled_quantity == 12
        # VWAP = (4*21000 + 8*21001) / 12 = 21000.6666...
        assert abs(ev_agg.filled_price - (21000.0 * 4 + 21001.0 * 8) / 12.0) < 1e-6

        # 2. If BOTH OTFM3116R and OTFM3122R fail/empty on MARKET -> REJECTED FILL_UNVERIFIED (never phantom fill!)
        c.fail_daily_orders = True
        ev_unv = await brk.submit_order(OrderRequest(
            symbol="MNQZ26", side=OrderSide.BUY, order_type=OrderType.MARKET,
            quantity=2, price=21000.0, asset_class="US_FUTURE",
        ))
        assert ev_unv.status == OrderStatus.REJECTED
        assert "FILL_UNVERIFIED" in ev_unv.message

        # 3. OTFM3120R failure during reconcile_remote_positions MUST NOT wipe ledger, and fails closed if empty
        store = JsonPositionStore(tmp_path / "preserve_ledger.json")
        brk_dry_seed = KisFuturesLiveBrokerAdapter(client=_FakeRestClient(), dry_run=True, initial_capital=50_000.0)
        seed_runner = NqLiveTradingRunner(feed=IbkrFuturesFeed("NQ"), broker=brk_dry_seed, config=NqQuadConfig.from_profile("dual_core"), position_store=store)
        sig_on = EngineSignal("E4_ON", 1, 20.0, 40.0, 1100, "08:25", True, None, 1.0, 1250.0, 4)
        seed_runner.strategy.evaluate_bar = lambda *a, **kw: sig_on
        await seed_runner.process_bar(MinuteBar("NQ", datetime(2026, 12, 9, 15, 55, tzinfo=et), 21000.0, 21001.0, 20999.0, 21000.0, 500))
        assert store.load()

        c.fail_unpaid = True
        brk_rec = KisFuturesLiveBrokerAdapter(client=c, dry_run=False, initial_capital=50_000.0)
        rec_runner = NqLiveTradingRunner(feed=IbkrFuturesFeed("NQ"), broker=brk_rec, config=NqQuadConfig.from_profile("dual_core"), position_store=store)
        rec_runner.reconcile_startup_state()
        assert rec_runner._active_trade is not None
        assert store.load()  # Ledger MUST remain intact!

        # 4. OTFM3122R failure during _ensure_protective_stops_armed does NOT clear pending or duplicate STOPs;
        #    OTFM3122R failure during stop-cancel guard keeps _active_trade intact (does not assume stop disappeared!)
        c.fail_daily_orders = True
        c.fail_cancel = True
        brk_rec._pending_orders["existing_stop"] = OrderRequest("MNQZ26", OrderSide.SELL, OrderType.STOP, 4)  # dummy entry to confirm not cleared
        await rec_runner._ensure_protective_stops_armed(datetime(2026, 12, 9, 18, 0, tzinfo=et))
        assert "existing_stop" in brk_rec._pending_orders
        await rec_runner._close_active_trade("ON_PREMACRO_EXIT", 21010.0, datetime(2026, 12, 10, 8, 25, tzinfo=et))
        assert rec_runner._active_trade is not None  # Did NOT bypass cancel guard on OTFM3122R failure!

        # 5. Deferred Thursday rollover after E4_ON closes at 08:25 ET on roll_date (Dec 10, 2026)
        roll_feed = IbkrFuturesFeed(symbol_root="NQ")
        roll_feed._ib = SimpleNamespace(qualifyContractsAsync=lambda con: asyncio.sleep(0))
        roll_feed._build_contract = lambda ym: SimpleNamespace(lastTradeDateOrContractMonth=ym, localSymbol="NQH7")
        roll_feed._contract = SimpleNamespace(lastTradeDateOrContractMonth="202612", localSymbol="NQZ6")
        brk_roll = KisFuturesLiveBrokerAdapter(client=_FakeRestClient(), dry_run=True, initial_capital=50_000.0)
        runner_roll = NqLiveTradingRunner(feed=roll_feed, broker=brk_roll, config=NqQuadConfig.from_profile("dual_core"))
        runner_roll.nq_symbol, runner_roll.mnq_symbol = "NQZ26", "MNQZ26"
        runner_roll._cur_cme_date = "2026-12-09"
        runner_roll.strategy.evaluate_bar = lambda *a, **kw: sig_on
        await runner_roll.process_bar(MinuteBar("NQ", datetime(2026, 12, 9, 15, 55, tzinfo=et), 21000.0, 21001.0, 20999.0, 21000.0, 500))
        # Dec 9 18:00 ET rolls cme_date to 2026-12-10 (Thu roll_date) while E4_ON is still open -> skips rollover
        await runner_roll.process_bar(MinuteBar("NQ", datetime(2026, 12, 9, 18, 0, tzinfo=et), 21005.0, 21006.0, 21004.0, 21005.0, 300))
        assert runner_roll.nq_symbol == "NQZ26"
        runner_roll.strategy.evaluate_bar = lambda *a, **kw: None
        # Dec 10 08:25 ET E4_ON closes; next bar 08:26 ET MUST immediately execute deferred rollover to NQH27/MNQH27!
        await runner_roll.process_bar(MinuteBar("NQ", datetime(2026, 12, 10, 8, 25, tzinfo=et), 21010.0, 21011.0, 21009.0, 21010.0, 400))
        assert runner_roll._active_trade is None
        await runner_roll.process_bar(MinuteBar("NQ", datetime(2026, 12, 10, 8, 26, tzinfo=et), 21010.0, 21011.0, 21009.0, 21010.0, 400))
        assert runner_roll.nq_symbol == "NQH27" and runner_roll.mnq_symbol == "MNQH27"
        assert roll_feed._rollover_requested is True

        # 6. Intraday protective STOP failure re-arms on next bar
        runner_roll._active_trade = None
        brk_rearm = KisFuturesLiveBrokerAdapter(client=_FakeRestClient(), dry_run=True, initial_capital=50_000.0)
        fail_first_stop = {"done": False}
        orig_sub = brk_rearm.submit_order

        async def _fail_once_stop(req: OrderRequest):
            if req.order_type == OrderType.STOP and not fail_first_stop["done"]:
                fail_first_stop["done"] = True
                from v4.adapters._broker_common import make_reject_event
                return make_reject_event(req, datetime.now(et), "TEMP_STOP_FAIL")
            return await orig_sub(req)

        brk_rearm.submit_order = _fail_once_stop
        runner_rearm = NqLiveTradingRunner(feed=IbkrFuturesFeed("NQ"), broker=brk_rearm, config=NqQuadConfig.from_profile("dual_core"))
        sig_id = EngineSignal("E1_ORB", 1, 10.0, 20.0, 120, "14:50", False, 50, 0.55, 1100.0, 4)
        runner_rearm.strategy.evaluate_bar = lambda *a, **kw: sig_id
        await runner_rearm.process_bar(MinuteBar("NQ", datetime(2026, 12, 3, 9, 45, tzinfo=et), 21000.0, 21002.0, 20999.0, 21001.0, 800))
        assert runner_rearm._active_trade is not None
        assert not runner_rearm._active_trade.stop_order_ids  # Failed at entry
        runner_rearm.strategy.evaluate_bar = lambda *a, **kw: None
        await runner_rearm.process_bar(MinuteBar("NQ", datetime(2026, 12, 3, 9, 46, tzinfo=et), 21001.0, 21002.0, 21000.0, 21001.5, 500))
        assert runner_rearm.mnq_symbol in runner_rearm._active_trade.stop_order_ids  # Re-armed intraday!

    asyncio.run(_run())


def test_round4_stale_stop_retry_unpaid_delta_multi_row_timing_pending_exit_and_yyyymmdd():
    from v4.nq.strategies.base import EngineSignal

    class _R4Client(_FakeRestClient):
        def __init__(self):
            super().__init__()
            self.unpaid_seq = []
            self.unpaid_idx = 0
            self.fail_daily_orders = False
            self.order_seq = 95000

        def _send_request(self, method: str, url: str, headers=None, params=None, json=None, timeout=10):
            tr_id = (headers or {}).get("tr_id", "")
            self.calls.append((method, tr_id, url, params, json))
            if tr_id == TR_UNPAID:
                if self.unpaid_seq:
                    row_payload = self.unpaid_seq[min(self.unpaid_idx, len(self.unpaid_seq) - 1)]
                    self.unpaid_idx += 1
                    return _FakeResponse({"rt_cd": "0", "output": row_payload})
                return _FakeResponse({"rt_cd": "0", "output": []})
            if tr_id == TR_DAILY_ORDERS and self.fail_daily_orders:
                return _FakeResponse({"rt_cd": "1", "msg1": "ERR"})
            if tr_id == TR_ORDER:
                self.order_seq += 1
                return _FakeResponse({"rt_cd": "0", "output": {"ODNO": str(self.order_seq)}})
            return _FakeResponse({"rt_cd": "0", "output": []})

    async def _run():
        et = ZoneInfo("US/Eastern")
        # 1. Expired overnight STOP ID is cleared + retried at 18:01 ET after 18:00 ET failure
        c = _R4Client()
        brk = KisFuturesLiveBrokerAdapter(client=_FakeRestClient(), dry_run=True, initial_capital=50_000.0)
        fail_1800 = {"active": False}
        orig_sub = brk.submit_order

        async def _sub_with_1800_fail(req: OrderRequest):
            if req.order_type == OrderType.STOP and fail_1800["active"]:
                from v4.adapters._broker_common import make_reject_event
                return make_reject_event(req, datetime.now(et), "TEMP_1800_FAIL")
            return await orig_sub(req)

        brk.submit_order = _sub_with_1800_fail
        r = NqLiveTradingRunner(feed=IbkrFuturesFeed("NQ"), broker=brk, config=NqQuadConfig.from_profile("dual_core"))
        sig_on = EngineSignal("E4_ON", 1, 20.0, 40.0, 1100, "08:25", True, None, 1.0, 1250.0, 4)
        r.strategy.evaluate_bar = lambda *a, **kw: sig_on
        await r.process_bar(MinuteBar("NQ", datetime(2026, 12, 3, 15, 55, tzinfo=et), 21000.0, 21001.0, 20999.0, 21000.0, 500))
        old_oid = r._active_trade.stop_order_ids[r.mnq_symbol]
        brk._pending_orders.clear()  # Simulate 17:00 ET DAY order expiry
        fail_1800["active"] = True
        await r.process_bar(MinuteBar("NQ", datetime(2026, 12, 3, 18, 0, tzinfo=et), 21002.0, 21003.0, 21001.0, 21002.0, 200))
        assert r.mnq_symbol not in r._active_trade.stop_order_ids  # Stale old_oid MUST be cleared!
        assert r._stop_recheck_needed is True
        fail_1800["active"] = False
        await r.process_bar(MinuteBar("NQ", datetime(2026, 12, 3, 18, 1, tzinfo=et), 21002.0, 21003.0, 21001.0, 21002.0, 200))
        assert r.mnq_symbol in r._active_trade.stop_order_ids
        assert r._active_trade.stop_order_ids[r.mnq_symbol] != old_oid

        # 2. OTFM3120R unpaid delta fallback catches real MARKET fill even if OTFM3116R/3122R lag
        c.unpaid_seq = [
            [],  # pre_unpaid_qty = 0
            [{"ovrs_futr_fx_pdno": "MNQZ26", "ustl_qty": "3", "sll_buy_dvsn_cd": "02", "pchs_avg_pric": "21000.25", "now_pric": "21000.25"}],
        ]
        c.fail_daily_orders = True
        brk_delta = KisFuturesLiveBrokerAdapter(client=c, dry_run=False, initial_capital=50_000.0)

        class _FastClock(type(brk_delta.clock)):
            async def sleep(self, seconds: float) -> None:
                return None

        brk_delta.clock = _FastClock()
        ev_d = await brk_delta.submit_order(OrderRequest(
            symbol="MNQZ26", side=OrderSide.BUY, order_type=OrderType.MARKET,
            quantity=3, price=21000.0, asset_class="US_FUTURE", is_entry=True,
        ))
        assert ev_d.status == OrderStatus.FILLED and ev_d.filled_quantity == 3

        # 3. reconcile_remote_positions aggregates multiple OTFM3120R rows for same symbol
        c_multi = _R4Client()
        c_multi.unpaid_seq = [[
            {"ovrs_futr_fx_pdno": "MNQZ26", "ustl_qty": "2", "sll_buy_dvsn_cd": "02", "pchs_avg_pric": "21000.00", "now_pric": "21010.00"},
            {"ovrs_futr_fx_pdno": "MNQZ26", "ustl_qty": "4", "sll_buy_dvsn_cd": "02", "pchs_avg_pric": "21003.00", "now_pric": "21010.00"},
        ]]
        brk_m = KisFuturesLiveBrokerAdapter(client=c_multi, dry_run=False, initial_capital=50_000.0)
        reconciled = brk_m.reconcile_remote_positions()
        assert reconciled["MNQZ26"].quantity == 6
        assert abs(reconciled["MNQZ26"].avg_price - 21002.0) < 1e-6

        # 4. EOD_EXIT fires right at 14:49 close (= 14:50:00) & ON_PREMACRO_EXIT fires right at 08:24 close (= 08:25:00)
        brk_eod = KisFuturesLiveBrokerAdapter(client=_FakeRestClient(), dry_run=True, initial_capital=50_000.0)
        r_eod = NqLiveTradingRunner(feed=IbkrFuturesFeed("NQ"), broker=brk_eod, config=NqQuadConfig.from_profile("dual_core"))
        sig_id = EngineSignal("E1_ORB", 1, 10.0, 20.0, 120, "14:50", False, 50, 0.55, 1100.0, 4)
        r_eod.strategy.evaluate_bar = lambda *a, **kw: sig_id
        await r_eod.process_bar(MinuteBar("NQ", datetime(2026, 12, 3, 14, 30, tzinfo=et), 21000.0, 21001.0, 20999.0, 21000.0, 500))
        r_eod.strategy.evaluate_bar = lambda *a, **kw: None
        await r_eod.process_bar(MinuteBar("NQ", datetime(2026, 12, 3, 14, 49, tzinfo=et), 21000.0, 21002.0, 20999.0, 21001.0, 500))
        assert r_eod._active_trade is None  # Exited immediately on 14:49 close (14:50:00)!

        # 5. Failed first LIMIT_TP exit retains pending_exit_reason even if next bar price reverses back inside (sl, tp)
        brk_tp = KisFuturesLiveBrokerAdapter(client=_FakeRestClient(), dry_run=True, initial_capital=50_000.0)
        r_tp = NqLiveTradingRunner(feed=IbkrFuturesFeed("NQ"), broker=brk_tp, config=NqQuadConfig.from_profile("dual_core"))
        r_tp.strategy.evaluate_bar = lambda *a, **kw: sig_id
        await r_tp.process_bar(MinuteBar("NQ", datetime(2026, 12, 3, 9, 45, tzinfo=et), 21000.0, 21001.0, 20999.0, 21000.0, 500))
        r_tp.strategy.evaluate_bar = lambda *a, **kw: None
        fail_next_mkt_exit = {"fail": True}
        orig_tp_sub = brk_tp.submit_order

        async def _sub_tp(req: OrderRequest):
            if req.reduce_only and req.order_type == OrderType.MARKET and fail_next_mkt_exit["fail"]:
                from v4.adapters._broker_common import make_reject_event
                return make_reject_event(req, datetime.now(et), "TEMP_MKT_FAIL")
            return await orig_tp_sub(req)

        brk_tp.submit_order = _sub_tp
        # Bar hits TP (21020.25), cancel succeeds, MARKET fails once
        await r_tp.process_bar(MinuteBar("NQ", datetime(2026, 12, 3, 9, 46, tzinfo=et), 21001.0, 21025.0, 21001.0, 21015.0, 500))
        assert r_tp._active_trade is not None and r_tp._active_trade.pending_exit_reason == "LIMIT_TP"
        # Next bar reverses to 21005 (inside SL..TP) -> MUST still retry LIMIT_TP and close!
        fail_next_mkt_exit["fail"] = False
        await r_tp.process_bar(MinuteBar("NQ", datetime(2026, 12, 3, 9, 47, tzinfo=et), 21014.0, 21014.0, 21004.0, 21005.0, 500))
        assert r_tp._active_trade is None

        # 6. IBKR refresh_contract_if_rolled treats qualified 8-digit "20261218" as matching "202612" (no false restart)
        f8 = IbkrFuturesFeed(symbol_root="NQ")
        f8._ib = SimpleNamespace(qualifyContractsAsync=lambda c: asyncio.sleep(0))
        f8._build_contract = lambda ym: SimpleNamespace(lastTradeDateOrContractMonth=ym, localSymbol="NQH7")
        f8._contract = SimpleNamespace(lastTradeDateOrContractMonth="20261218", localSymbol="NQZ6")
        assert await f8.refresh_contract_if_rolled(as_of=date(2026, 12, 3)) is False
        assert f8._rollover_requested is False
        assert await f8.refresh_contract_if_rolled(as_of=date(2026, 12, 10)) is True
        assert f8._rollover_requested is True

    asyncio.run(_run())


def test_round5_stop_rearm_position_check_opposite_abort_backfill_chunked_warmup_rollover_pin_reduce_only_and_bars_held(tmp_path):
    from v4.nq.strategies.base import EngineSignal
    from v4.position_store import JsonPositionStore

    class _R5Client(_FakeRestClient):
        def __init__(self):
            super().__init__()
            self.unpaid_rows = []
            self.fill_rows = []
            self.daily_order_rows = []
            self.order_seq = 98000
            self.submitted_orders = []

        def _send_request(self, method: str, url: str, headers=None, params=None, json=None, timeout=10):
            tr_id = (headers or {}).get("tr_id", "")
            self.calls.append((method, tr_id, url, params, json))
            if tr_id == TR_ORDER:
                self.order_seq += 1
                self.submitted_orders.append(json)
                return _FakeResponse({"rt_cd": "0", "output": {"ODNO": str(self.order_seq)}})
            if tr_id == TR_CANCEL:
                return _FakeResponse({"rt_cd": "0", "msg1": "OK"})
            if tr_id == TR_UNPAID:
                return _FakeResponse({"rt_cd": "0", "output": self.unpaid_rows})
            if tr_id == TR_DAILY_ORDERS:
                return _FakeResponse({"rt_cd": "0", "output": self.daily_order_rows})
            if tr_id == TR_DAILY_FILLS:
                return _FakeResponse({"rt_cd": "0", "output": self.fill_rows})
            return _FakeResponse({"rt_cd": "0", "output": []})

    async def _run():
        et = ZoneInfo("US/Eastern")
        # 1A. _ensure_protective_stops_armed checks OTFM3120R: when flat on exchange, MUST clear trade & NOT submit naked STOP!
        c1 = _R5Client()
        c1.fill_rows = [{"ODNO": "98001", "FM_CCLD_PRIC": "21000.00", "FM_CCLD_QTY": "4"}]
        brk1 = KisFuturesLiveBrokerAdapter(client=c1, dry_run=False, initial_capital=50_000.0)

        class _FastClock(type(brk1.clock)):
            async def sleep(self, seconds: float) -> None:
                return None

        brk1.clock = _FastClock()
        r1 = NqLiveTradingRunner(feed=IbkrFuturesFeed("NQ"), broker=brk1, config=NqQuadConfig.from_profile("dual_core"))
        sig_on = EngineSignal("E4_ON", 1, 20.0, 40.0, 1100, "08:25", True, None, 1.0, 1250.0, 4)
        r1.strategy.evaluate_bar = lambda *a, **kw: sig_on
        c1.unpaid_rows = []  # pre entry
        # Pre-seed post entry unpaid row for 15:55 check? Just fake fill directly via fill_rows (98001),
        # then simulate STOP (98002) already filled on exchange before 18:00 ET!
        await r1.process_bar(MinuteBar("NQ", datetime(2026, 12, 3, 15, 55, tzinfo=et), 21000.0, 21001.0, 20999.0, 21000.0, 500))
        assert r1._active_trade is not None
        stop_oid = r1._active_trade.stop_order_ids[r1.mnq_symbol]
        c1.fill_rows.append({"ODNO": stop_oid, "FM_CCLD_PRIC": "20980.00", "FM_CCLD_QTY": "4"})
        c1.unpaid_rows = []  # Exchange already flat!
        c1.submitted_orders.clear()
        await r1.process_bar(MinuteBar("NQ", datetime(2026, 12, 3, 18, 0, tzinfo=et), 20985.0, 20986.0, 20984.0, 20985.0, 200))
        assert r1._active_trade is None
        assert len(c1.submitted_orders) == 0  # MUST NOT submit a naked opening STOP on flat account!

        # 1B. _close_active_trade detects opposite-direction remote position and aborts (no double flip!)
        c_opp = _R5Client()
        c_opp.fill_rows = [{"ODNO": "98001", "FM_CCLD_PRIC": "21000.00", "FM_CCLD_QTY": "4"}]
        brk_opp = KisFuturesLiveBrokerAdapter(client=c_opp, dry_run=False, initial_capital=50_000.0)
        brk_opp.clock = _FastClock()
        r_opp = NqLiveTradingRunner(feed=IbkrFuturesFeed("NQ"), broker=brk_opp, config=NqQuadConfig.from_profile("dual_core"))
        r_opp.strategy.evaluate_bar = lambda *a, **kw: sig_on
        await r_opp.process_bar(MinuteBar("NQ", datetime(2026, 12, 3, 15, 55, tzinfo=et), 21000.0, 21001.0, 20999.0, 21000.0, 500))
        assert r_opp._active_trade is not None
        c_opp.unpaid_rows = [{"ovrs_futr_fx_pdno": r_opp.mnq_symbol, "ustl_qty": "4", "sll_buy_dvsn_cd": "01", "now_pric": "20970.00"}]  # SHORT on exchange while LONG tracked!
        c_opp.submitted_orders.clear()
        await r_opp._close_active_trade("TEST_OPP", 20970.0, datetime(2026, 12, 3, 16, 5, tzinfo=et))
        assert r_opp._external_position_block is True
        assert len(c_opp.submitted_orders) == 0  # Aborted closing SELL order!

        # 2. _backfill_stream_bars marks source="IBKR_BACKFILL", and process_bar skips entry on backfill bars
        bf_feed = IbkrFuturesFeed("NQ")
        b1 = SimpleNamespace(date=datetime(2026, 12, 3, 14, 44, tzinfo=timezone.utc), open=1, high=2, low=1, close=1.5, volume=10)
        b2 = SimpleNamespace(date=datetime(2026, 12, 3, 14, 45, tzinfo=timezone.utc), open=2, high=3, low=2, close=2.5, volume=10)
        b3 = SimpleNamespace(date=datetime(2026, 12, 3, 14, 46, tzinfo=timezone.utc), open=3, high=4, low=3, close=3.5, volume=10)
        bf_feed._emit_closed_bar(b1)
        assert bf_feed._backfill_stream_bars([b1, b2, b3]) == 1
        ev_bf = await bf_feed._queue.get()
        ev_bf2 = await bf_feed._queue.get()
        assert ev_bf.bar.source == "IBKR_TWS" and ev_bf2.bar.source == "IBKR_BACKFILL"

        brk_bf = KisFuturesLiveBrokerAdapter(client=_FakeRestClient(), dry_run=True, initial_capital=50_000.0)
        r_bf = NqLiveTradingRunner(feed=bf_feed, broker=brk_bf, config=NqQuadConfig.from_profile("dual_core"))
        r_bf.strategy.evaluate_bar = lambda *a, **kw: sig_on
        await r_bf.process_bar(ev_bf2.bar)
        assert r_bf._active_trade is None  # Backfill bar MUST NOT open a new live trade!

        # 3. fetch_warmup_bars("5 D", max_chunk_days=2) chunks into <=2D calls cleanly
        chunk_calls = []

        class _ChunkIB:
            async def reqHistoricalDataAsync(self, contract, **kwargs):
                chunk_calls.append((kwargs["durationStr"], kwargs["endDateTime"]))
                idx = len(chunk_calls)
                base_dt = datetime(2026, 12, 4 - idx, 14, 30, tzinfo=timezone.utc)
                return [SimpleNamespace(date=base_dt, open=1, high=2, low=1, close=1.5, volume=10)]

        f_chunk = IbkrFuturesFeed("NQ")
        f_chunk._ib = _ChunkIB()
        f_chunk._contract = SimpleNamespace(localSymbol="NQZ6", lastTradeDateOrContractMonth="20261218")
        bars_c = await f_chunk.fetch_warmup_bars(duration_str="5 D", max_chunk_days=2)
        assert len(chunk_calls) == 3  # 2D + 2D + 1D
        assert all(int(d.split()[0]) <= 2 for d, _ in chunk_calls)
        assert len(bars_c) == 3 and bars_c[0].dt < bars_c[-1].dt

        # 4 & 6. run() pins pre-roll active contract BEFORE feed.start() AND adjusts bars_held across warmup bars!
        store_r5 = JsonPositionStore(tmp_path / "r5_ledger.json")
        brk_seed = KisFuturesLiveBrokerAdapter(client=_FakeRestClient(), dry_run=True, initial_capital=50_000.0)
        r_seed = NqLiveTradingRunner(feed=IbkrFuturesFeed("NQ"), broker=brk_seed, config=NqQuadConfig.from_profile("dual_core"), position_store=store_r5)
        r_seed.nq_symbol, r_seed.mnq_symbol = "NQZ26", "MNQZ26"
        sig_id = EngineSignal("E1_ORB", 1, 10.0, 20.0, 120, "14:50", False, 50, 0.55, 1100.0, 4)
        r_seed.strategy.evaluate_bar = lambda *a, **kw: sig_id
        entry_t = datetime(2026, 12, 9, 9, 45, tzinfo=et)
        await r_seed.process_bar(MinuteBar("NQ", entry_t, 21000.0, 21001.0, 20999.0, 21000.0, 500))

        class _PinIB:
            async def connectAsync(self, *a, **kw): return None
            def reqMarketDataType(self, *a): return None
            async def qualifyContractsAsync(self, c): return [c]
            def isConnected(self): return True
            def disconnect(self): return None
            async def reqHistoricalDataAsync(self, c, **kw):
                return [
                    SimpleNamespace(date=datetime(2026, 12, 9, 14, 46 + i, tzinfo=timezone.utc), open=21001, high=21002, low=21000, close=21001, volume=100)
                    for i in range(10)
                ]

        f_pin = IbkrFuturesFeed("NQ", ib_factory=_PinIB)
        f_pin._build_contract = lambda ym: SimpleNamespace(lastTradeDateOrContractMonth=ym, localSymbol=f"NQ_{ym}")
        async def _empty_stream():
            return
            yield  # pragma: no cover
        f_pin.stream_events = _empty_stream
        brk_pin = KisFuturesLiveBrokerAdapter(client=_FakeRestClient(), dry_run=True, initial_capital=50_000.0)
        r_pin = NqLiveTradingRunner(feed=f_pin, broker=brk_pin, config=NqQuadConfig.from_profile("dual_core"), position_store=store_r5)
        await r_pin.run(dry_run=True)
        assert f_pin._contract.lastTradeDateOrContractMonth == "202612"  # Pinned to Z26 (202612)!
        assert r_pin._active_trade is not None
        assert r_pin._active_trade.bars_held == 10  # Adjusted across 10 missed bars in warmup!

        # 5. _apply_local_fill on reduce_only order for untracked symbol MUST NOT spawn phantom Position
        brk_red = KisFuturesLiveBrokerAdapter(client=_FakeRestClient(), dry_run=True, initial_capital=50_000.0)
        ev_red = await brk_red.submit_order(OrderRequest(
            symbol="MNQZ26", side=OrderSide.BUY, order_type=OrderType.MARKET,
            quantity=3, price=21000.0, asset_class="US_FUTURE", is_entry=False, reduce_only=True,
        ))
        assert ev_red.status == OrderStatus.FILLED
        assert brk_red.get_position("MNQZ26") is None

    asyncio.run(_run())


def test_round6_unpin_rollover_after_post_roll_restart_and_unpaid_delta_exit_price(tmp_path):
    from v4.nq.strategies.base import EngineSignal
    from v4.position_store import JsonPositionStore

    class _R6Client(_FakeRestClient):
        def __init__(self):
            super().__init__()
            self.unpaid_seq = []
            self.unpaid_idx = 0
            self.order_seq = 99000

        def _send_request(self, method: str, url: str, headers=None, params=None, json=None, timeout=10):
            tr_id = (headers or {}).get("tr_id", "")
            self.calls.append((method, tr_id, url, params, json))
            if tr_id == TR_UNPAID:
                if self.unpaid_seq:
                    row_payload = self.unpaid_seq[min(self.unpaid_idx, len(self.unpaid_seq) - 1)]
                    self.unpaid_idx += 1
                    return _FakeResponse({"rt_cd": "0", "output": row_payload})
                return _FakeResponse({"rt_cd": "0", "output": []})
            if tr_id == TR_DAILY_ORDERS:
                return _FakeResponse({"rt_cd": "1", "msg1": "ERR"})
            if tr_id == TR_ORDER:
                self.order_seq += 1
                return _FakeResponse({"rt_cd": "0", "output": {"ODNO": str(self.order_seq)}})
            return _FakeResponse({"rt_cd": "0", "output": []})

    async def _run():
        et = ZoneInfo("US/Eastern")
        # 1. Post-roll restart keeps Z26 pinned until exit, then unpin MUST refresh IBKR from 202612 -> 202703
        store = JsonPositionStore(tmp_path / "r6_ledger.json")
        brk_seed = KisFuturesLiveBrokerAdapter(client=_FakeRestClient(), dry_run=True, initial_capital=50_000.0)
        r_seed = NqLiveTradingRunner(feed=IbkrFuturesFeed("NQ"), broker=brk_seed, config=NqQuadConfig.from_profile("dual_core"), position_store=store)
        r_seed.nq_symbol, r_seed.mnq_symbol = "NQZ26", "MNQZ26"
        sig_on = EngineSignal("E4_ON", 1, 20.0, 40.0, 1100, "08:25", True, None, 1.0, 1250.0, 4)
        r_seed.strategy.evaluate_bar = lambda *a, **kw: sig_on
        await r_seed.process_bar(MinuteBar("NQ", datetime(2026, 12, 9, 15, 55, tzinfo=et), 21000.0, 21001.0, 20999.0, 21000.0, 500))
        assert r_seed._active_trade is not None

        # Restart on Dec 10 (roll date: __init__ already resolves H27)
        class _PostRollIB:
            async def connectAsync(self, *a, **kw): return None
            def reqMarketDataType(self, *a): return None
            async def qualifyContractsAsync(self, c): return [c]
            def isConnected(self): return True
            def disconnect(self): return None
            async def reqHistoricalDataAsync(self, c, **kw):
                return [
                    SimpleNamespace(date=datetime(2026, 12, 10, 13, 0 + i, tzinfo=timezone.utc), open=21005, high=21006, low=21004, close=21005, volume=100)
                    for i in range(10)
                ]

        from v4.models import BarCloseEvent
        feed_post = IbkrFuturesFeed("NQ", ib_factory=_PostRollIB)
        feed_post._build_contract = lambda ym: SimpleNamespace(lastTradeDateOrContractMonth=ym, localSymbol=f"NQ_{ym}")
        feed_post._contract = SimpleNamespace(lastTradeDateOrContractMonth="202612", localSymbol="NQ_202612")
        pinned_during_stream = []

        async def _post_roll_stream():
            pinned_during_stream.append((feed_post.contract_month, feed_post._contract.lastTradeDateOrContractMonth))
            exit_dt = datetime(2026, 12, 10, 8, 24, tzinfo=et)
            yield BarCloseEvent(symbol="NQ", dt=exit_dt, bar=MinuteBar("NQ", exit_dt, 21010.0, 21012.0, 21009.0, 21011.0, 300))

        feed_post.stream_events = _post_roll_stream
        brk_post = KisFuturesLiveBrokerAdapter(client=_FakeRestClient(), dry_run=True, initial_capital=50_000.0)
        r_post = NqLiveTradingRunner(feed=feed_post, broker=brk_post, config=NqQuadConfig.from_profile("dual_core"), position_store=store)
        r_post.nq_symbol, r_post.mnq_symbol = "NQH27", "MNQH27"
        await r_post.run(dry_run=True)

        assert pinned_during_stream == [("202612", "202612")]
        assert r_post._active_trade is None
        assert r_post._feed_contract_pinned is False
        assert feed_post._contract.lastTradeDateOrContractMonth == "202703"
        assert feed_post._rollover_requested is True

        # 2. OTFM3120R unpaid delta fallback on partial exit MUST NOT TypeError on missing now_pric and MUST use NOW_PRIC/req.price
        c = _R6Client()
        brk = KisFuturesLiveBrokerAdapter(client=c, dry_run=False, initial_capital=50_000.0)

        class _FastClock(type(brk.clock)):
            async def sleep(self, seconds: float) -> None:
                return None

        brk.clock = _FastClock()
        # Pre-seed long 4 MNQZ26 @ 21000.0
        from v4.models import Position
        brk._positions["MNQZ26"] = Position(symbol="MNQZ26", quantity=4, avg_price=21000.0, asset_class="US_FUTURE")

        # Partial exit 2 contracts: sym_rows has uppercase PCHS_AVG_PRIC + NOW_PRIC=21050.0 -> exit fill MUST use 21050.0!
        c.unpaid_seq = [
            [{"OVRS_FUTR_FX_PDNO": "MNQZ26", "USTL_QTY": "4", "SLL_BUY_DVSN_CD": "02", "PCHS_AVG_PRIC": "21000.00"}],
            [{"OVRS_FUTR_FX_PDNO": "MNQZ26", "USTL_QTY": "2", "SLL_BUY_DVSN_CD": "02", "PCHS_AVG_PRIC": "21000.00", "NOW_PRIC": "21050.00"}],
        ]
        c.unpaid_idx = 0
        ev_exit1 = await brk.submit_order(OrderRequest(
            symbol="MNQZ26", side=OrderSide.SELL, order_type=OrderType.MARKET,
            quantity=2, price=21045.0, asset_class="US_FUTURE", is_entry=False, reduce_only=True,
        ))
        assert ev_exit1.status == OrderStatus.FILLED and ev_exit1.filled_quantity == 2
        assert abs(ev_exit1.filled_price - 21050.0) < 1e-6

        # Second partial exit 1 contract: sym_rows lacks now_pric/NOW_PRIC completely -> no TypeError, uses req.price=21040.0!
        c.unpaid_seq = [
            [{"OVRS_FUTR_FX_PDNO": "MNQZ26", "USTL_QTY": "2", "SLL_BUY_DVSN_CD": "02", "PCHS_AVG_PRIC": "21000.00"}],
            [{"OVRS_FUTR_FX_PDNO": "MNQZ26", "USTL_QTY": "1", "SLL_BUY_DVSN_CD": "02", "PCHS_AVG_PRIC": "21000.00"}],
        ]
        c.unpaid_idx = 0
        ev_exit2 = await brk.submit_order(OrderRequest(
            symbol="MNQZ26", side=OrderSide.SELL, order_type=OrderType.MARKET,
            quantity=1, price=21040.0, asset_class="US_FUTURE", is_entry=False, reduce_only=True,
        ))
        assert ev_exit2.status == OrderStatus.FILLED and ev_exit2.filled_quantity == 1
        assert abs(ev_exit2.filled_price - 21040.0) < 1e-6

    asyncio.run(_run())


def test_round7_all_six_safety_guards(tmp_path):
    from v4.models import Position
    from v4.nq.strategies.base import EngineSignal
    from v4.position_store import JsonPositionStore

    class _R7Client(_FakeRestClient):
        def __init__(self):
            super().__init__()
            self.unpaid_rows = []
            self.fill_rows = []
            self.daily_order_rows = []
            self.order_seq = 91000
            self.fail_market_for = set()
            self.reject_all_orders = False

        def _send_request(self, method: str, url: str, headers=None, params=None, json=None, timeout=10):
            tr_id = (headers or {}).get("tr_id", "")
            self.calls.append((method, tr_id, url, params, json))
            if tr_id == TR_MARGIN:
                return _FakeResponse({"rt_cd": "0", "output": {"tot_evlu_amt": "50000.00"}})
            if tr_id == TR_ORDER:
                payload = json or {}
                sym = payload.get("OVRS_FUTR_FX_PDNO", "")
                if self.reject_all_orders or (payload.get("PRIC_DVSN_CD") == "2" and sym in self.fail_market_for):
                    return _FakeResponse({"rt_cd": "1", "msg1": "SIMULATED_REJECT"})
                self.order_seq += 1
                odno = str(self.order_seq)
                if payload.get("PRIC_DVSN_CD") == "2":
                    self.fill_rows.append({
                        "ODNO": odno,
                        "CCLD_PRIC": "21020.00",
                        "CCLD_QTY": str(payload.get("FM_ORD_QTY") or "1"),
                    })
                return _FakeResponse({"rt_cd": "0", "output": {"ODNO": odno}})
            if tr_id == TR_CANCEL:
                return _FakeResponse({"rt_cd": "0", "msg1": "OK"})
            if tr_id == TR_UNPAID:
                return _FakeResponse({"rt_cd": "0", "output": list(self.unpaid_rows)})
            if tr_id == TR_DAILY_ORDERS:
                return _FakeResponse({"rt_cd": "0", "output": list(self.daily_order_rows)})
            if tr_id == TR_DAILY_FILLS:
                return _FakeResponse({"rt_cd": "0", "output": list(self.fill_rows)})
            return _FakeResponse({"rt_cd": "0", "output": []})

    async def _run():
        et = ZoneInfo("US/Eastern")

        # Bug 1: LIMIT_TP pending_exit_reason retry with exch_closed_q > 0 and prev_stop_ids={} books at price, NOT sl_fallback!
        c1 = _R7Client()
        brk1 = KisFuturesLiveBrokerAdapter(client=c1, dry_run=False, initial_capital=50_000.0)

        class _FastClock(type(brk1.clock)):
            async def sleep(self, seconds: float) -> None:
                return None

        brk1.clock = _FastClock()
        brk1._positions["MNQZ26"] = Position(symbol="MNQZ26", quantity=2, avg_price=21000.0, asset_class="US_FUTURE", contract_multiplier=2.0, direction=1)
        r1 = NqLiveTradingRunner(feed=IbkrFuturesFeed("NQ"), broker=brk1, config=NqQuadConfig.from_profile("dual_core"))
        r1.nq_symbol, r1.mnq_symbol = "NQZ26", "MNQZ26"
        r1._cur_cme_date = "2026-12-03"
        sig_id = EngineSignal("E1_ORB", 1, 20.0, 20.0, 120, "14:50", False, 50, 0.55, 1100.0, 4)
        from v4.nq.live_runner import ActiveLiveTrade
        r1._active_trade = ActiveLiveTrade(
            signal=sig_id, entry_cme_date="2026-12-03", entry_price=21000.0,
            tp_price=21020.0, nq_qty=0, mnq_qty=2, nq_symbol="NQZ26", mnq_symbol="MNQZ26",
            stop_order_ids={}, pending_exit_reason="LIMIT_TP",
        )
        c1.unpaid_rows = []  # Already closed on CME after prior unverified MARKET TP exit!
        await r1.process_bar(MinuteBar("NQ", datetime(2026, 12, 3, 10, 5, tzinfo=et), 21019.0, 21021.0, 21018.0, 21020.0, 500))
        assert r1._active_trade is None
        assert r1._daily_pnl > 0.0  # Profit booked around 21020.0, NOT SL 20980.0!

        # Bug 2: Entry FILL_UNVERIFIED fails closed -> locks new entries AND calls emergency_kill_switch to flatten legs
        brk2 = KisFuturesLiveBrokerAdapter(client=_FakeRestClient(), dry_run=True, initial_capital=50_000.0)
        orig_sub2 = brk2.submit_order
        ks_calls2 = []
        orig_ks2 = brk2.emergency_kill_switch

        async def _spy_ks2(reason: str = ""):
            ks_calls2.append(reason)
            return await orig_ks2(reason)

        brk2.emergency_kill_switch = _spy_ks2

        async def _sub_unverif(req: OrderRequest):
            if req.is_entry and req.symbol.startswith("MNQ"):
                from v4.adapters._broker_common import make_reject_event
                return make_reject_event(req, datetime.now(et), "FILL_UNVERIFIED:99999")
            return await orig_sub2(req)

        brk2.submit_order = _sub_unverif
        r2 = NqLiveTradingRunner(feed=IbkrFuturesFeed("NQ"), broker=brk2, config=NqQuadConfig.from_profile("dual_core"))
        r2.strategy.evaluate_bar = lambda *a, **kw: EngineSignal("E1_ORB", 1, 10.0, 20.0, 120, "14:50", False, 50, 0.55, 3000.0, 15)
        await r2.process_bar(MinuteBar("NQ", datetime(2026, 12, 3, 9, 45, tzinfo=et), 21000.0, 21002.0, 20999.0, 21000.0, 800))
        assert r2._external_position_block is True
        assert r2._active_trade is None
        assert len(ks_calls2) == 1 and "ENTRY_FILL_UNVERIFIED" in ks_calls2[0]
        assert not brk2.get_positions()  # NQ filled leg was also flattened by kill switch!

        # Bug 3: IBKR_BACKFILL bars increment bars_held WITHOUT firing historical TP/SL MARKET exits
        brk3 = KisFuturesLiveBrokerAdapter(client=_FakeRestClient(), dry_run=True, initial_capital=50_000.0)
        r3 = NqLiveTradingRunner(feed=IbkrFuturesFeed("NQ"), broker=brk3, config=NqQuadConfig.from_profile("dual_core"))
        r3.strategy.evaluate_bar = lambda *a, **kw: sig_id
        await r3.process_bar(MinuteBar("NQ", datetime(2026, 12, 3, 9, 45, tzinfo=et), 21000.0, 21001.0, 20999.0, 21000.0, 500, source="IBKR_TWS"))
        r3.strategy.evaluate_bar = lambda *a, **kw: None
        assert r3._active_trade is not None
        # Backfill bar touched TP=21020.25 and reversed to close=20995.0 -> MUST NOT close on stale backfill bar!
        await r3.process_bar(MinuteBar("NQ", datetime(2026, 12, 3, 9, 46, tzinfo=et), 21000.0, 21025.0, 20994.0, 20995.0, 500, source="IBKR_BACKFILL"))
        assert r3._active_trade is not None and r3._active_trade.bars_held == 1

        # Bug 4: emergency_kill_switch Step 3 failure MUST NOT add sym to locally_flattened (allows Step 4 remote flatten!)
        c4 = _R7Client()
        c4.fail_market_for = {"MNQZ26"}
        c4.unpaid_rows = [{"ovrs_futr_fx_pdno": "MNQZ26", "ustl_qty": "2", "sll_buy_dvsn_cd": "02", "now_pric": "21010.00"}]
        brk4 = KisFuturesLiveBrokerAdapter(client=c4, dry_run=False, initial_capital=50_000.0)
        brk4.clock = _FastClock()
        brk4._positions["MNQZ26"] = Position(symbol="MNQZ26", quantity=2, avg_price=21000.0, asset_class="US_FUTURE", contract_multiplier=2.0, direction=1)
        ks_res = await brk4.emergency_kill_switch("FAIL_STEP3")
        assert len(ks_res["flattened_positions"]) == 0  # Rejected flattens NOT falsely reported as flattened!
        market_orders_4 = [c for c in c4.calls if c[1] == TR_ORDER and c[4].get("PRIC_DVSN_CD") == "2"]
        assert len(market_orders_4) == 2  # Both Step 3 AND Step 4 attempted MNQZ26 because Step 3 failed!

        # Bug 5: Crash recovery after offline STOP fill records realized PnL into _daily_pnl & DailyRiskGuard (trips circuit breaker!)
        store5 = JsonPositionStore(tmp_path / "r7_offline_ledger.json")
        brk_seed5 = KisFuturesLiveBrokerAdapter(client=_FakeRestClient(), dry_run=True, initial_capital=50_000.0)
        r_seed5 = NqLiveTradingRunner(feed=IbkrFuturesFeed("NQ"), broker=brk_seed5, config=NqQuadConfig.from_profile("dual_core"), position_store=store5)
        sig_big = EngineSignal("E1_ORB", 1, 80.0, 120.0, 120, "14:50", False, 50, 0.55, 2500.0, 15)
        r_seed5.strategy.evaluate_bar = lambda *a, **kw: sig_big
        await r_seed5.process_bar(MinuteBar("NQ", datetime(2026, 12, 3, 9, 45, tzinfo=et), 21000.0, 21001.0, 20999.0, 21000.0, 500))
        assert r_seed5._active_trade is not None

        c5 = _R7Client()
        c5.unpaid_rows = []  # Offline STOP filled!
        qty_map5 = {
            r_seed5._active_trade.nq_symbol: r_seed5._active_trade.nq_qty,
            r_seed5._active_trade.mnq_symbol: r_seed5._active_trade.mnq_qty,
        }
        # Entry bought 1 NQ + 5 MNQ (or allocated legs) @ 21000.25 -> offline STOP filled @ 20920.25 (-80pt -> -$2400 < -$2200)
        c5.fill_rows = [
            {"ODNO": oid, "CCLD_PRIC": "20920.25", "CCLD_QTY": str(max(1, qty_map5.get(sym, 1)))}
            for sym, oid in r_seed5._active_trade.stop_order_ids.items()
        ]
        brk_rec5 = KisFuturesLiveBrokerAdapter(client=c5, dry_run=False, initial_capital=50_000.0)
        r_rec5 = NqLiveTradingRunner(feed=IbkrFuturesFeed("NQ"), broker=brk_rec5, config=NqQuadConfig.from_profile("dual_core"), position_store=store5)
        r_rec5.reconcile_startup_state()
        assert r_rec5._active_trade is None
        assert r_rec5._daily_pnl < -2200.0
        assert r_rec5.risk_guard.is_circuit_broken is True

        # Bug 6: Partial/failed exit (exit_fail_count=1) re-arms protective STOP for surviving MNQ leg immediately!
        brk6 = KisFuturesLiveBrokerAdapter(client=_FakeRestClient(), dry_run=True, initial_capital=50_000.0)
        orig_sub6 = brk6.submit_order

        async def _fail_mnq_exit_once(req: OrderRequest):
            if req.reduce_only and req.order_type == OrderType.MARKET and req.symbol.startswith("MNQ"):
                from v4.adapters._broker_common import make_reject_event
                return make_reject_event(req, datetime.now(et), "TEMP_MNQ_EXIT_FAIL")
            return await orig_sub6(req)

        brk6.submit_order = _fail_mnq_exit_once
        r6 = NqLiveTradingRunner(feed=IbkrFuturesFeed("NQ"), broker=brk6, config=NqQuadConfig.from_profile("dual_core"))
        r6.strategy.evaluate_bar = lambda *a, **kw: EngineSignal("E1_ORB", 1, 10.0, 20.0, 120, "14:50", False, 50, 0.55, 3000.0, 15)
        await r6.process_bar(MinuteBar("NQ", datetime(2026, 12, 3, 9, 45, tzinfo=et), 21000.0, 21001.0, 20999.0, 21000.0, 500))
        r6.strategy.evaluate_bar = lambda *a, **kw: None
        assert r6._active_trade.nq_qty >= 1 and r6._active_trade.mnq_qty >= 1
        # Trigger EOD_EXIT at 14:50: NQ exits, MNQ fails once (exit_fail_count=1) -> MNQ STOP MUST stay armed!
        await r6.process_bar(MinuteBar("NQ", datetime(2026, 12, 3, 14, 50, tzinfo=et), 21005.0, 21006.0, 21004.0, 21005.0, 400))
        assert r6._active_trade is not None
        assert r6._active_trade.exit_fail_count == 1
        assert r6._active_trade.nq_qty == 0 and r6._active_trade.mnq_qty >= 1
        assert r6.mnq_symbol in r6._active_trade.stop_order_ids

    asyncio.run(_run())


def test_round8_all_eight_verified_fixes(tmp_path):
    from v4.adapters.kis_futures.orders import PATH_DAILY_CCLD, PATH_DAILY_ORDER, PATH_MARGIN, PATH_UNPD
    from v4.models import BarCloseEvent, Position
    from v4.nq.models import MNQ_COMM_SIDE, MNQ_POINT_VALUE
    from v4.nq.strategies.base import EngineSignal
    from v4.position_store import JsonPositionStore

    class _R8Client(_FakeRestClient):
        def __init__(self):
            super().__init__()
            self.unpaid_rows = []
            self.fill_rows = []
            self.daily_order_rows = []
            self.fail_daily_orders = False
            self.fail_cancel_once_with_dt_mismatch = False
            self.fail_all_cancels = False
            self.order_seq = 77000
            self.forced_order_dt = "20261202"
            self.force_market_unverified = False

        def _send_request(self, method: str, url: str, headers=None, params=None, json=None, timeout=10):
            tr_id = (headers or {}).get("tr_id", "")
            self.calls.append((method, tr_id, url, params, json))
            if tr_id == TR_MARGIN:
                return _FakeResponse({"rt_cd": "0", "output": {"tot_evlu_amt": "50000.00"}})
            if tr_id == TR_ORDER:
                payload = json or {}
                self.order_seq += 1
                odno = str(self.order_seq)
                if payload.get("PRIC_DVSN_CD") == "2" and not self.force_market_unverified:
                    self.fill_rows.append({
                        "ODNO": odno,
                        "CCLD_PRIC": "21000.00",
                        "CCLD_QTY": str(payload.get("FM_ORD_QTY") or "1"),
                    })
                return _FakeResponse({"rt_cd": "0", "output": {"ODNO": odno, "ORD_DT": self.forced_order_dt}})
            if tr_id == TR_CANCEL:
                if self.fail_all_cancels:
                    return _FakeResponse({"rt_cd": "1", "msg1": "STOP_CANCEL_LOCKED"})
                if self.fail_cancel_once_with_dt_mismatch:
                    req_dt = (json or {}).get("ORGN_ORD_DT")
                    if req_dt != self.forced_order_dt:
                        return _FakeResponse({"rt_cd": "1", "msg1": "WRONG_ORD_DT"})
                return _FakeResponse({"rt_cd": "0", "msg1": "OK"})
            if tr_id == TR_UNPAID:
                return _FakeResponse({"rt_cd": "0", "output": list(self.unpaid_rows)})
            if tr_id == TR_DAILY_ORDERS:
                if self.fail_daily_orders:
                    return _FakeResponse({"rt_cd": "1", "msg1": "ORD_ERR"})
                return _FakeResponse({"rt_cd": "0", "output": list(self.daily_order_rows)})
            if tr_id == TR_DAILY_FILLS:
                return _FakeResponse({"rt_cd": "0", "output": list(self.fill_rows)})
            return _FakeResponse({"rt_cd": "0", "output": []})

    async def _run():
        et = ZoneInfo("US/Eastern")

        # Bug 1: Official KIS TR_ID <-> Path mapping
        assert TR_MARGIN == "OTFM1411R" and PATH_MARGIN.endswith("/inquire-deposit")
        assert TR_UNPAID == "OTFM1412R" and PATH_UNPD.endswith("/inquire-unpd")
        assert TR_DAILY_ORDERS == "OTFM3120R" and PATH_DAILY_ORDER.endswith("/inquire-daily-order")
        assert TR_DAILY_FILLS == "OTFM3122R" and PATH_DAILY_CCLD.endswith("/inquire-daily-ccld")

        # Bug 2: Prefixed ledger keys must NOT fabricate false offline closes or apply NQ $20/pt (10x) multiplier to MNQ
        store2 = JsonPositionStore(tmp_path / "r8_ledger.json")
        brk_seed2 = KisFuturesLiveBrokerAdapter(client=_FakeRestClient(), dry_run=True, initial_capital=50_000.0)
        r_seed2 = NqLiveTradingRunner(feed=IbkrFuturesFeed("NQ"), broker=brk_seed2, config=NqQuadConfig.from_profile("dual_core"), position_store=store2)
        sig_mnq = EngineSignal("E1_ORB", 1, 20.0, 40.0, 120, "14:50", False, 50, 0.55, 500.0, 5)
        r_seed2.strategy.evaluate_bar = lambda *a, **kw: sig_mnq
        await r_seed2.process_bar(MinuteBar("NQ", datetime(2026, 12, 3, 9, 45, tzinfo=et), 21000.0, 21001.0, 20999.0, 21000.0, 500))
        assert r_seed2._active_trade is not None and r_seed2._active_trade.mnq_qty == 5 and r_seed2._active_trade.nq_qty == 0
        stop_oid2 = r_seed2._active_trade.stop_order_ids[r_seed2.mnq_symbol]

        # 2a: Restart while 5 MNQ is STILL OPEN remotely -> daily_pnl MUST remain 0.0 and active trade restored
        c2a = _R8Client()
        c2a.unpaid_rows = [{
            "ovrs_futr_fx_pdno": r_seed2.mnq_symbol, "ustl_qty": "5", "sll_buy_dvsn_cd": "02",
            "pchs_avg_pric": "21000.25", "now_pric": "21005.00",
        }]
        brk_open2 = KisFuturesLiveBrokerAdapter(client=c2a, dry_run=False, initial_capital=50_000.0)
        r_open2 = NqLiveTradingRunner(feed=IbkrFuturesFeed("NQ"), broker=brk_open2, config=NqQuadConfig.from_profile("dual_core"), position_store=store2)
        r_open2.reconcile_startup_state()
        assert r_open2._active_trade is not None
        assert abs(r_open2._daily_pnl) < 1e-9
        assert r_open2.risk_guard.is_circuit_broken is False

        # 2b: Restart after offline 5 MNQ STOP fill @ 20980.25 (-20pt * 5 * $2 - comm) -> MUST use MNQ $2/pt (~-$212.40), NOT 10x (~-$2,012)!
        c2b = _R8Client()
        c2b.unpaid_rows = []
        c2b.fill_rows = [{"ODNO": stop_oid2, "CCLD_PRIC": "20980.25", "CCLD_QTY": "5"}]
        brk_closed2 = KisFuturesLiveBrokerAdapter(client=c2b, dry_run=False, initial_capital=50_000.0)
        r_closed2 = NqLiveTradingRunner(feed=IbkrFuturesFeed("NQ"), broker=brk_closed2, config=NqQuadConfig.from_profile("dual_core"), position_store=store2)
        r_closed2.reconcile_startup_state()
        expected_mnq_loss = -20.0 * 5 * MNQ_POINT_VALUE - (2.0 * MNQ_COMM_SIDE * 5)
        assert abs(r_closed2._daily_pnl - expected_mnq_loss) < 1e-6
        assert r_closed2.risk_guard.is_circuit_broken is False

        # Bug 3: OTFM3001U caches output.ORD_DT, and cancel_order() falls back to TR_DAILY_ORDERS ORD_DT on mismatch
        c3 = _R8Client()
        c3.forced_order_dt = "20261202"
        brk3 = KisFuturesLiveBrokerAdapter(client=c3, dry_run=False, initial_capital=50_000.0)
        ev3 = await brk3.submit_order(OrderRequest(
            symbol="MNQZ26", side=OrderSide.SELL, order_type=OrderType.STOP,
            quantity=2, price=20950.0, stop_price=20950.0, asset_class="US_FUTURE",
        ))
        assert brk3._order_dates[ev3.order_id] == "20261202"
        assert await brk3.cancel_order(ev3.order_id, symbol="MNQZ26", qty=2) is True
        cancel_req3 = [c for c in c3.calls if c[1] == TR_CANCEL][-1]
        assert cancel_req3[4]["ORGN_ORD_DT"] == "20261202"

        # Simulate stale cached date + TR_DAILY_ORDERS mismatch recovery in cancel_order()
        c3.fail_cancel_once_with_dt_mismatch = True
        brk3._order_dates[ev3.order_id] = "20261203"  # Wrong KST midnight date
        c3.daily_order_rows = [{"ODNO": ev3.order_id, "ORD_DT": "20261202"}]
        assert await brk3.cancel_order(ev3.order_id, symbol="MNQZ26", qty=2) is True
        assert brk3._order_dates[ev3.order_id] == "20261202"

        # Bug 4 & Bug 5: Exchange-STOP early-return unpins contract AND rollover re-warms CausalFeatureTracker
        class _RewarmIB:
            async def connectAsync(self, *a, **kw): return None
            def reqMarketDataType(self, *a): return None
            async def qualifyContractsAsync(self, c): return [c]
            def isConnected(self): return True
            def disconnect(self): return None
            async def reqHistoricalDataAsync(self, c, **kw):
                ym = getattr(c, "lastTradeDateOrContractMonth", "202703")
                base_px = 25000.0 if ym == "202703" else 21000.0
                return [
                    SimpleNamespace(
                        date=datetime(2026, 12, 10, 5, 0 + i, tzinfo=timezone.utc),  # 00:00..00:04 ET
                        open=base_px, high=base_px + 2.0, low=base_px - 1.0, close=base_px + 1.0, volume=100,
                    )
                    for i in range(5)
                ]

        c4 = _R8Client()
        brk4 = KisFuturesLiveBrokerAdapter(client=c4, dry_run=False, initial_capital=50_000.0)

        class _FastClock(type(brk4.clock)):
            async def sleep(self, seconds: float) -> None:
                return None

        brk4.clock = _FastClock()
        feed4 = IbkrFuturesFeed("NQ", ib_factory=_RewarmIB)
        feed4._ib = _RewarmIB()
        feed4._build_contract = lambda ym: SimpleNamespace(lastTradeDateOrContractMonth=ym, localSymbol=f"NQ_{ym}")
        feed4._contract = SimpleNamespace(lastTradeDateOrContractMonth="202612", localSymbol="NQ_202612")
        feed4.contract_month = "202612"
        r4 = NqLiveTradingRunner(feed=feed4, broker=brk4, config=NqQuadConfig.from_profile("dual_core"))
        r4.nq_symbol, r4.mnq_symbol = "NQH27", "MNQH27"
        r4._cur_cme_date = "2026-12-10"
        r4._feed_contract_pinned = True
        # Warm old Z26 mid_open around 21000.0
        snap_old = r4.tracker.update(datetime(2026, 12, 10, 0, 0, tzinfo=et), 21000.0, 21002.0, 20999.0, 21000.0, 100.0)
        assert abs(snap_old.mid_open - 21000.0) < 1e-6

        brk4._positions["MNQZ26"] = Position(symbol="MNQZ26", quantity=2, avg_price=21000.0, asset_class="US_FUTURE", contract_multiplier=2.0, direction=1)
        from v4.nq.live_runner import ActiveLiveTrade
        r4._active_trade = ActiveLiveTrade(
            signal=sig_mnq, entry_cme_date="2026-12-09", entry_price=21000.0,
            tp_price=21040.0, nq_qty=0, mnq_qty=2, nq_symbol="NQZ26", mnq_symbol="MNQZ26",
            stop_order_ids={}, contract_month="202612",
        )
        c4.unpaid_rows = []  # Already closed on CME -> hits exchange-closed early return!
        await r4._close_active_trade("ON_PREMACRO_EXIT", 20980.0, datetime(2026, 12, 10, 8, 24, tzinfo=et))
        assert r4._active_trade is None
        assert r4._feed_contract_pinned is False
        assert feed4._contract.lastTradeDateOrContractMonth == "202703"
        assert feed4._rollover_requested is True
        # Tracker was re-warmed on 202703 contract (~25000.0), erasing stale 21000.0 Z26 mid_open!
        snap_new = r4.tracker.update(datetime(2026, 12, 10, 8, 25, tzinfo=et), 25001.0, 25002.0, 25000.0, 25001.0, 100.0)
        assert abs(snap_new.mid_open - 25000.0) < 1e-6

        # Bug 6: ENTRY_FILL_UNVERIFIED kill switch captures real _realized_pnl from flattened leg
        brk6 = KisFuturesLiveBrokerAdapter(client=_FakeRestClient(), dry_run=True, initial_capital=50_000.0)
        orig_sub6 = brk6.submit_order

        async def _sub_unverif6(req: OrderRequest):
            if req.is_entry and req.symbol.startswith("MNQ"):
                from v4.adapters._broker_common import make_reject_event
                return make_reject_event(req, datetime.now(et), "FILL_UNVERIFIED:88888")
            return await orig_sub6(req)

        brk6.submit_order = _sub_unverif6
        r6 = NqLiveTradingRunner(feed=IbkrFuturesFeed("NQ"), broker=brk6, config=NqQuadConfig.from_profile("dual_core"))
        r6.strategy.evaluate_bar = lambda *a, **kw: EngineSignal("E1_ORB", 1, 10.0, 20.0, 120, "14:50", False, 50, 0.55, 3000.0, 15)
        await r6.process_bar(MinuteBar("NQ", datetime(2026, 12, 3, 9, 45, tzinfo=et), 21000.0, 21002.0, 20999.0, 21000.0, 800))
        assert brk6._realized_pnl < 0.0
        assert abs(r6._daily_pnl - brk6._realized_pnl) < 1e-6 and r6._daily_pnl < 0.0

        # Bug 7A: emergency_kill_switch aborts MARKET flattens if TR_DAILY_ORDERS query fails OR STOP cancel fails
        c7a = _R8Client()
        c7a.fail_daily_orders = True
        brk7a = KisFuturesLiveBrokerAdapter(client=c7a, dry_run=False, initial_capital=50_000.0)
        brk7a.clock = _FastClock()
        brk7a._positions["MNQZ26"] = Position(symbol="MNQZ26", quantity=2, avg_price=21000.0, asset_class="US_FUTURE", contract_multiplier=2.0, direction=1)
        res7a = await brk7a.emergency_kill_switch("ORD_QUERY_FAIL")
        assert res7a["orders_query_failed"] is True
        assert [c for c in c7a.calls if c[1] == TR_ORDER] == []

        c7a2 = _R8Client()
        c7a2.fail_all_cancels = True
        c7a2.daily_order_rows = [{"ODNO": "66001", "OVRS_FUTR_FX_PDNO": "MNQZ26", "NCCS_QTY": "2", "ORD_DT": "20261202"}]
        brk7a2 = KisFuturesLiveBrokerAdapter(client=c7a2, dry_run=False, initial_capital=50_000.0)
        brk7a2.clock = _FastClock()
        brk7a2._positions["MNQZ26"] = Position(symbol="MNQZ26", quantity=2, avg_price=21000.0, asset_class="US_FUTURE", contract_multiplier=2.0, direction=1)
        res7a2 = await brk7a2.emergency_kill_switch("CANCEL_FAIL")
        assert "66001" in res7a2["uncancelled_orders"]
        assert [c for c in c7a2.calls if c[1] == TR_ORDER] == []

        # Bug 7B: Step 3 FILL_UNVERIFIED MUST block Step 4 duplicate MARKET flatten (prevents opposite flip!)
        c7b = _R8Client()
        c7b.force_market_unverified = True
        c7b.unpaid_rows = [{"ovrs_futr_fx_pdno": "MNQZ26", "ustl_qty": "2", "sll_buy_dvsn_cd": "02", "now_pric": "21010.00"}]
        brk7b = KisFuturesLiveBrokerAdapter(client=c7b, dry_run=False, initial_capital=50_000.0)
        brk7b.clock = _FastClock()
        brk7b._positions["MNQZ26"] = Position(symbol="MNQZ26", quantity=2, avg_price=21000.0, asset_class="US_FUTURE", contract_multiplier=2.0, direction=1)
        await brk7b.emergency_kill_switch("STEP3_UNVERIF")
        mkt_orders_7b = [c for c in c7b.calls if c[1] == TR_ORDER and (c[4] or {}).get("PRIC_DVSN_CD") == "2"]
        assert len(mkt_orders_7b) == 1  # Strictly NO Step 4 duplicate MARKET flatten!

        # Bug 8A: Opposite-direction remote position on startup & STOP re-arm fails closed without clearing silently
        store8 = JsonPositionStore(tmp_path / "r8_opp_ledger.json")
        store8.save({"nq_quad_alpha_v1:MNQZ26": Position(
            symbol="MNQZ26", quantity=2, avg_price=21000.0, asset_class="US_FUTURE",
            contract_multiplier=2.0, direction=1, strategy_id="nq_quad_alpha_v1",
            metadata={"nq_trade": {
                "engine": "E1_ORB", "direction": 1, "entry_cme_date": "2026-12-03",
                "entry_price": 21000.0, "sl_dist": 10.0, "tp_dist": 20.0, "tp_price": 21020.0,
                "max_hold": 120, "eod_time": "14:50", "allow_overnight": False,
                "nq_symbol": "NQZ26", "mnq_symbol": "MNQZ26", "stop_order_ids": {"MNQZ26": "55001"},
            }},
        )})
        c8a = _R8Client()
        c8a.unpaid_rows = [{"ovrs_futr_fx_pdno": "MNQZ26", "ustl_qty": "2", "sll_buy_dvsn_cd": "01", "pchs_avg_pric": "21010.00", "now_pric": "21010.00"}]
        brk8a = KisFuturesLiveBrokerAdapter(client=c8a, dry_run=False, initial_capital=50_000.0)
        brk8a._positions = {"MNQZ26": Position(
            symbol="MNQZ26", quantity=2, avg_price=21010.0, direction=-1,
            strategy_id="nq_quad_alpha_v1", metadata={"nq_trade": store8.load()["nq_quad_alpha_v1:MNQZ26"].metadata["nq_trade"]},
        )}
        brk8a.reconcile_remote_positions = lambda ps=None: dict(brk8a._positions)
        r8a = NqLiveTradingRunner(feed=IbkrFuturesFeed("NQ"), broker=brk8a, config=NqQuadConfig.from_profile("dual_core"), position_store=store8)
        r8a.reconcile_startup_state()
        assert r8a._external_position_block is True and r8a._active_trade is None

        # Also check _ensure_protective_stops_armed detects opp_open_code="01" directly on OTFM1412R
        brk8a_rearm = KisFuturesLiveBrokerAdapter(client=c8a, dry_run=False, initial_capital=50_000.0)
        r8a_rearm = NqLiveTradingRunner(feed=IbkrFuturesFeed("NQ"), broker=brk8a_rearm, config=NqQuadConfig.from_profile("dual_core"))
        r8a_rearm._active_trade = ActiveLiveTrade(
            signal=sig_mnq, entry_cme_date="2026-12-03", entry_price=21000.0,
            tp_price=21040.0, nq_qty=0, mnq_qty=2, nq_symbol="NQZ26", mnq_symbol="MNQZ26",
            stop_order_ids={},
        )
        await r8a_rearm._ensure_protective_stops_armed(datetime(2026, 12, 3, 10, 0, tzinfo=et))
        assert r8a_rearm._external_position_block is True and r8a_rearm._active_trade is None

        # Bug 8B: Backfill bar sets _stop_recheck_needed=True so 1st live bar reconciles offline STOP fill!
        c8b = _R8Client()
        brk8b = KisFuturesLiveBrokerAdapter(client=c8b, dry_run=False, initial_capital=50_000.0)
        brk8b.clock = _FastClock()
        r8b = NqLiveTradingRunner(feed=IbkrFuturesFeed("NQ"), broker=brk8b, config=NqQuadConfig.from_profile("dual_core"))
        r8b.strategy.evaluate_bar = lambda *a, **kw: sig_mnq
        c8b.unpaid_rows = [{"ovrs_futr_fx_pdno": r8b.mnq_symbol, "ustl_qty": "2", "sll_buy_dvsn_cd": "02", "pchs_avg_pric": "21000.00", "now_pric": "21000.00"}]
        await r8b.process_bar(MinuteBar("NQ", datetime(2026, 12, 3, 9, 45, tzinfo=et), 21000.0, 21001.0, 20999.0, 21000.0, 500, source="IBKR_TWS"))
        r8b.strategy.evaluate_bar = lambda *a, **kw: None
        assert r8b._active_trade is not None
        stop_oid8b = r8b._active_trade.stop_order_ids[r8b.mnq_symbol]
        # Disconnect backfill while STOP filled on CME @ 20980.0
        c8b.unpaid_rows = []
        c8b.fill_rows.append({"ODNO": stop_oid8b, "CCLD_PRIC": "20980.00", "CCLD_QTY": str(r8b._active_trade.mnq_qty)})
        await r8b.process_bar(MinuteBar("NQ", datetime(2026, 12, 3, 9, 46, tzinfo=et), 20985.0, 20999.0, 20979.0, 20995.0, 500, source="IBKR_BACKFILL"))
        assert r8b._stop_recheck_needed is True and r8b._active_trade is not None
        # First live bar after reconnect detects STOP fill immediately!
        await r8b.process_bar(MinuteBar("NQ", datetime(2026, 12, 3, 9, 47, tzinfo=et), 20995.0, 21001.0, 20994.0, 21000.0, 500, source="IBKR_TWS"))
        assert r8b._active_trade is None

    asyncio.run(_run())
