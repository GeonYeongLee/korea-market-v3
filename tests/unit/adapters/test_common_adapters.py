"""Unit tests for v4/adapters/common/* and Phase 1 bug-fix regressions."""
from __future__ import annotations

import asyncio
from datetime import datetime
from pathlib import Path
from unittest.mock import MagicMock
from zoneinfo import ZoneInfo

import pytest

from tests.fakes_v4 import FakeBroker, FakeClock, make_v4_strategy
from v4.adapters.common import (
    HttpResponse,
    JsonDailyStateStore,
    JsonlAuditSink,
    JsonPositionStore,
    OsFileLock,
    ProcessLockError,
    RequestsHttpTransport,
    atomic_write_json,
)
from v4.adapters.common._futures_ledger import apply_futures_fill
from v4.core.assets import Currency
from v4.core.models import OrderRequest, OrderSide, OrderStatus, OrderType, Position
from v4.core.models.portfolio import Position as CorePosition
from v4.core.ports.risk import DailyRiskGuard
from v4.engines.spot.order_executor import SpotOrderExecutor as OrderExecutor


def test_atomic_io_and_os_file_lock(tmp_path: Path) -> None:
    p = tmp_path / "sub" / "state.json"
    atomic_write_json(p, {"a": 1, "dt": datetime(2026, 12, 8, 9, 0)})
    assert '"a": 1' in p.read_text(encoding="utf-8")

    cyc: list = []
    cyc.append(cyc)
    with pytest.raises(ValueError):
        atomic_write_json(p, cyc)
    # Temp files cleaned up on failure
    assert list(p.parent.glob("*.tmp.*")) == []

    lock_path = tmp_path / "res.lock"
    with OsFileLock(lock_path):
        contender = OsFileLock(lock_path, wait_timeout=0.05)
        with pytest.raises(ProcessLockError):
            contender.acquire()
    # Re-acquire cleanly after release
    with OsFileLock(lock_path):
        pass


def test_json_stores_and_jsonl_audit_sink(tmp_path: Path) -> None:
    dt_naive = datetime(2026, 12, 8, 9, 5)
    store_naive = JsonPositionStore(tmp_path / "pos.json")
    pos = CorePosition("005930", quantity=10, avg_price=50_000.0, entry_dt=dt_naive, strategy_id="aw", metadata={"k": 1})
    store_naive.upsert(pos)
    loaded = store_naive.load()
    assert loaded["aw:005930"].entry_dt == dt_naive

    store_kst = JsonPositionStore(tmp_path / "pos.json", default_tz=ZoneInfo("Asia/Seoul"))
    loaded_kst = store_kst.load()
    assert loaded_kst["aw:005930"].entry_dt is not None and loaded_kst["aw:005930"].entry_dt.tzinfo == ZoneInfo("Asia/Seoul")

    rec = store_naive.reconcile_with_broker_positions({
        "005930": CorePosition("005930", quantity=10, avg_price=50_000.0),
        "000660": CorePosition("000660", quantity=5, avg_price=100_000.0),
    })
    assert rec["005930"].strategy_id == "aw"
    assert rec["000660"].strategy_id == "external"

    store_naive.remove("005930", strategy_id="aw")
    assert "aw:005930" not in store_naive.load()

    ds = JsonDailyStateStore(tmp_path / "daily.json")
    assert ds.load_state() == {}
    ds.save_state({"pnl": -120.5})
    assert ds.load_state()["pnl"] == -120.5

    audit_file = tmp_path / "audit.jsonl"
    sink = JsonlAuditSink(audit_file)
    sink.emit("ORDER_EVENT", dt_naive, symbol="005930", qty=10)
    sink.close()
    assert "ORDER_EVENT" in audit_file.read_text(encoding="utf-8")


def test_requests_http_transport_thread_local_and_close(monkeypatch) -> None:
    transport = RequestsHttpTransport()
    fake_resp = MagicMock()
    fake_resp.status_code = 200
    fake_resp.headers = {"Content-Type": "application/json"}
    fake_resp.text = '{"ok": true}'

    fake_sess = MagicMock()
    fake_sess.request.return_value = fake_resp
    monkeypatch.setattr("v4.adapters.common.transport.requests.Session", lambda: fake_sess)

    res = asyncio.run(transport.request("get", "https://example.local/ping", params={"a": 1}))
    assert isinstance(res, HttpResponse)
    assert res.status_code == 200 and res.json() == {"ok": True}
    asyncio.run(transport.close())
    fake_sess.close.assert_called_once()


def test_bugfix_4_us_equity_exit_permitted_under_circuit_breaker() -> None:
    strat = make_v4_strategy("pessimistic")
    guard = DailyRiskGuard(currency=Currency.USD, max_daily_loss=500_000.0, max_consecutive_losses=1)
    guard.on_trade_completed(-100.0)
    assert guard.is_circuit_broken is True

    # Simulate US_EQUITY strategy asset_class with existing open position
    from v4.core.assets import AssetClass

    strat.market_rules = type(
        "FakeUsRules",
        (),
        {"asset_class": AssetClass.US_EQUITY, "contract_multiplier": 1.0, "currency": "USD"},
    )()
    strat._pending_exit_symbols = set()
    strat._pending_buy_symbols = set()
    broker = FakeBroker(initial_capital=100_000.0)
    broker.positions["AAPL"] = Position("AAPL", quantity=10, avg_price=200.0, asset_class="US_EQUITY")
    executor = OrderExecutor(
        strategy=strat,
        broker=broker,
        clock=FakeClock(datetime(2026, 12, 8, 10, 0)),
        risk_guard=guard,
    )
    ev = asyncio.run(
        executor.submit_exit_order("AAPL", 10, 195.0, "STOP", datetime(2026, 12, 8, 10, 0))
    )
    assert ev is not None and ev.status == OrderStatus.FILLED


def test_bugfix_7_same_direction_pyramiding_weighted_average() -> None:
    # 1) Shared _futures_ledger.py apply_futures_fill
    positions: dict[str, Position] = {}
    trades: list = []
    dt1 = datetime(2026, 12, 8, 10, 0)
    dt2 = datetime(2026, 12, 8, 10, 5)
    _, cash, real_pnl, seq = apply_futures_fill(
        positions, trades, 50_000.0, 0.0, 1, "o1",
        OrderRequest("NQZ6", OrderSide.BUY, OrderType.MARKET, 1, asset_class="US_FUTURE"),
        20_000.0, dt1,
    )
    _, cash, real_pnl, seq = apply_futures_fill(
        positions, trades, cash, real_pnl, seq, "o2",
        OrderRequest("NQZ6", OrderSide.BUY, OrderType.MARKET, 2, asset_class="US_FUTURE"),
        20_300.0, dt2,
    )
    pos = positions["NQZ6"]
    assert pos.quantity == 3
    assert pos.avg_price == pytest.approx((20_000.0 + 2 * 20_300.0) / 3.0)

    # 2) SimFuturesBrokerAdapter.record_external_fill (same-direction weighted average)
    from v4.adapters.sim.futures import SimFuturesBrokerAdapter

    kb = SimFuturesBrokerAdapter(initial_capital=50_000.0)
    req1 = OrderRequest("NQZ26", OrderSide.SELL, OrderType.MARKET, 1, asset_class="US_FUTURE")
    req2 = OrderRequest("NQZ26", OrderSide.SELL, OrderType.MARKET, 1, asset_class="US_FUTURE")
    kb.record_external_fill("k1", req1, 21_000.0, dt1)
    kb.record_external_fill("k2", req2, 21_200.0, dt2)
    kpos = kb.get_position("NQZ26")
    assert kpos is not None and kpos.quantity == 2 and kpos.direction == -1
    assert kpos.avg_price == pytest.approx(21_100.0)
