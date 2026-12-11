"""Unit tests for adapters/common/* and Phase 1 bug-fix regressions."""
from __future__ import annotations

import asyncio
from collections.abc import Callable
from datetime import datetime
from pathlib import Path
from unittest.mock import MagicMock
from zoneinfo import ZoneInfo

import pytest

from adapters.common import (
    HttpResponse,
    JsonDailyStateStore,
    JsonlAuditSink,
    JsonPositionStore,
    OsFileLock,
    ProcessLockError,
    RequestsHttpTransport,
    atomic_write_json,
)
from adapters.common._futures_ledger import apply_futures_fill
from core.assets import Currency
from core.models import AccountBalance, OrderEvent, OrderRequest, OrderSide, OrderStatus, OrderType
from core.models.portfolio import Position as CorePosition
from core.ports import IBrokerPort, IClock
from core.ports.risk import DailyRiskGuard
from engines.spot.composite import CompositeSpotStrategy
from engines.spot.order_executor import SpotOrderExecutor as OrderExecutor
from app.bootstrap import discover_plugins


class FakeClock(IClock):
    def __init__(self, initial_dt: datetime | None = None) -> None:
        self._now = initial_dt or datetime(2026, 11, 26, 9, 0)

    def now(self) -> datetime:
        return self._now

    def sync_time(self, dt: datetime) -> None:
        self._now = dt

    async def sleep(self, seconds: float) -> None:
        return None


class FakeBroker(IBrokerPort):
    def __init__(self, initial_capital: float = 100_000.0) -> None:
        self.initial_capital = initial_capital
        self.cash = initial_capital
        self.positions: dict[str, CorePosition] = {}
        self.pending: dict[str, OrderEvent] = {}
        self.completed_trades: list = []
        self.submitted_requests: list[OrderRequest] = []
        self._callbacks: list[Callable[[OrderEvent], object]] = []
        self._current_dt: datetime | None = None
        self._seq = 1
        self.on_submit_hook: Callable[[OrderRequest], None] | None = None

    @property
    def broker_name(self) -> str:
        return "fake_broker"

    @property
    def account_id(self) -> str:
        return "fake"

    @property
    def is_simulated(self) -> bool:
        return True

    def capabilities(self):
        from core.ports.broker import BrokerCapabilities

        return BrokerCapabilities(supports_limit_tp=True, supports_extended_hours=True)

    def get_balance(self) -> AccountBalance:
        eq = self.cash + sum(p.current_price * p.quantity for p in self.positions.values())
        return AccountBalance(total_equity=eq, cash=self.cash, positions=dict(self.positions), initial_capital=self.initial_capital)

    def get_positions(self) -> dict[str, CorePosition]:
        return dict(self.positions)

    def get_position(self, symbol: str) -> CorePosition | None:
        return self.positions.get(symbol)

    def get_pending_orders(self) -> list[OrderEvent]:
        return list(self.pending.values())

    def get_completed_trades(self) -> list:
        return list(self.completed_trades)

    def on_execution_event(self, cb: Callable[[OrderEvent], object]) -> None:
        self._callbacks.append(cb)

    def on_bar(self, bar) -> None:  # type: ignore[override]
        self._current_dt = bar.dt
        pos = self.positions.get(bar.symbol)
        if pos:
            pos.current_price = bar.close

    def on_tick(self, tick) -> None:  # type: ignore[override]
        self._current_dt = tick.dt
        pos = self.positions.get(tick.symbol)
        if pos:
            pos.current_price = tick.price

    async def start(self) -> None:
        return None

    async def stop(self) -> None:
        return None

    async def check_connectivity(self) -> tuple[bool, str]:
        return True, "fake ready"

    def _emit(self, ev: OrderEvent) -> None:
        for cb in self._callbacks:
            cb(ev)

    async def submit_order(self, req: OrderRequest) -> OrderEvent:
        self.submitted_requests.append(req)
        if self.on_submit_hook is not None:
            self.on_submit_hook(req)
        oid = f"ord_{self._seq}"
        self._seq += 1
        dt = req.created_at or self._current_dt or datetime.now()
        base = req.price if (req.price and req.price > 0) else 0.0
        fill_p = float(base)
        if req.is_entry and not req.reduce_only:
            self.positions[req.symbol] = CorePosition(
                symbol=req.symbol, quantity=req.quantity, avg_price=fill_p,
                current_price=fill_p, entry_dt=dt,
            )
        elif req.reduce_only or not req.is_entry:
            pos = self.positions.get(req.symbol)
            if pos is not None:
                pos.quantity = 0
                self.positions.pop(req.symbol, None)
        ev = OrderEvent(
            order_id=oid, symbol=req.symbol, side=req.side, status=OrderStatus.FILLED,
            filled_price=fill_p, filled_quantity=req.quantity, cum_filled_quantity=req.quantity,
            commission=0.0, tax=0.0, net_pnl=0.0, dt=dt, tag=req.tag,
            is_entry=req.is_entry, reduce_only=req.reduce_only,
        )
        self._emit(ev)
        return ev

    async def cancel_order(self, order_id: str, symbol: str = "", qty: int | None = None) -> bool:
        pend = self.pending.pop(order_id, None)
        if pend is None:
            return False
        self._emit(
            OrderEvent(
                order_id=order_id, symbol=pend.symbol, side=pend.side,
                status=OrderStatus.CANCELLED, dt=self._current_dt,
                is_entry=pend.is_entry, reduce_only=pend.reduce_only,
            )
        )
        return True

    async def cancel_pending(self, symbol: str | None = None) -> list[str]:
        ids = [oid for oid, o in self.pending.items() if symbol is None or o.symbol == symbol]
        for oid in ids:
            await self.cancel_order(oid, symbol or "")
        return ids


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
    monkeypatch.setattr("adapters.common.transport.requests.Session", lambda: fake_sess)

    res = asyncio.run(transport.request("get", "https://example.local/ping", params={"a": 1}))
    assert isinstance(res, HttpResponse)
    assert res.status_code == 200 and res.json() == {"ok": True}
    asyncio.run(transport.close())
    fake_sess.close.assert_called_once()


def test_bugfix_4_us_equity_exit_permitted_under_circuit_breaker() -> None:
    discover_plugins()
    from core.registry import StrategyRegistry

    bp = StrategyRegistry.create("all_weather", execution_mode="pessimistic")
    if isinstance(bp, (list, tuple)):
        bp = bp[0]
    strat = CompositeSpotStrategy.from_blueprint(bp)
    guard = DailyRiskGuard(currency=Currency.USD, max_daily_loss=500_000.0, max_consecutive_losses=1)
    guard.on_trade_completed(-100.0)
    assert guard.is_circuit_broken is True

    # Simulate US_EQUITY strategy asset_class with existing open position
    from core.assets import AssetClass

    strat.market_rules = type(
        "FakeUsRules",
        (),
        {"asset_class": AssetClass.US_EQUITY, "contract_multiplier": 1.0, "currency": "USD"},
    )()
    strat._pending_exit_symbols = set()
    strat._pending_buy_symbols = set()
    broker = FakeBroker(initial_capital=100_000.0)
    broker.positions["AAPL"] = CorePosition("AAPL", quantity=10, avg_price=200.0, asset_class="US_EQUITY")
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
    positions: dict[str, CorePosition] = {}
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
    from adapters.sim.futures import SimFuturesBrokerAdapter

    kb = SimFuturesBrokerAdapter(initial_capital=50_000.0)
    req1 = OrderRequest("NQZ26", OrderSide.SELL, OrderType.MARKET, 1, asset_class="US_FUTURE")
    req2 = OrderRequest("NQZ26", OrderSide.SELL, OrderType.MARKET, 1, asset_class="US_FUTURE")
    kb.record_external_fill("k1", req1, 21_000.0, dt1)
    kb.record_external_fill("k2", req2, 21_200.0, dt2)
    kpos = kb.get_position("NQZ26")
    assert kpos is not None and kpos.quantity == 2 and kpos.direction == -1
    assert kpos.avg_price == pytest.approx(21_100.0)
