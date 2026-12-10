"""Tests for `step_down_krx_tick`, `LimitExitTracker`, and `OrderExecutor` TP LIMIT -> MARKET fallback."""

from __future__ import annotations

import asyncio
from datetime import datetime, timedelta

from tests.fakes_v4 import FakeBroker, FakeClock, make_v4_strategy
from v4.exit_execution import LimitExitTracker, step_down_krx_tick
from v4.models import OrderEvent, OrderRequest, OrderSide, OrderStatus, OrderType, Position
from v4.order_executor import OrderExecutor
from v4.risk import DailyRiskGuard


class _RestingSellBroker(FakeBroker):
    """FakeBroker variant where LIMIT SELL rests as PENDING until filled or cancelled."""

    def __init__(
        self, *, cancel_as_already_filled: bool = False, cancel_inconclusive: bool = False
    ) -> None:
        super().__init__()
        self.cancel_as_already_filled = cancel_as_already_filled
        self.cancel_inconclusive = cancel_inconclusive

    async def submit_order(self, req: OrderRequest) -> OrderEvent:
        if req.side == OrderSide.SELL and req.order_type == OrderType.LIMIT:
            self.submitted_requests.append(req)
            oid = f"ord_{self._seq}"
            self._seq += 1
            dt = req.created_at or self._current_dt or datetime.now()
            ev = OrderEvent(
                order_id=oid,
                symbol=req.symbol,
                side=req.side,
                status=OrderStatus.PENDING,
                requested_price=req.price or 0.0,
                requested_quantity=req.quantity,
                unfilled_quantity=req.quantity,
                submitted_at=None,
                dt=dt,
                tag=req.tag,
            )
            self.pending[oid] = ev
            self.emit(ev)
            return ev
        return await super().submit_order(req)

    async def cancel_order(self, order_id: str, symbol: str = "") -> bool:
        if self.cancel_inconclusive:
            return False
        if self.cancel_as_already_filled:
            pend = self.pending.pop(order_id, None)
            pos = self.positions.pop(symbol, None)
            if pend and pos:
                self.emit(
                    OrderEvent(
                        order_id=order_id,
                        symbol=symbol,
                        side=OrderSide.SELL,
                        status=OrderStatus.FILLED,
                        filled_quantity=pos.quantity,
                        cum_filled_quantity=pos.quantity,
                        filled_price=pend.requested_price,
                        dt=self._current_dt,
                        tag=pend.tag,
                    )
                )
            return False
        return await super().cancel_order(order_id, symbol=symbol)


def test_step_down_krx_tick_tier_boundaries() -> None:
    assert step_down_krx_tick(50_000.0, 1) == 49_950
    assert step_down_krx_tick(49_800.0, 1) == 49_750
    assert step_down_krx_tick(20_000.0, 1) == 19_990
    assert step_down_krx_tick(5_000.0, 1) == 4_995
    assert step_down_krx_tick(2_000.0, 1) == 1_999


def test_limit_exit_tracker_plan_scope() -> None:
    live = LimitExitTracker(enabled=True)
    for reason in (
        "SMART_TP_CLOSE_1M_NORMAL",
        "REALTIME_TP_FALLBACK_STOP",
        "SMART_STEP_UP_MATURED_EXIT",
    ):
        ot, px, upg = live.plan(OrderType.MARKET, 49_800.0, reason, False)
        assert ot == OrderType.LIMIT and px == 49_750.0 and upg is True

    for sl_reason in (
        "LOCKED_SL",
        "SMART_STEP_UP_TRAILING_SL",
        "GRACE_EMERGENCY_SL",
        "HARD_TIMEOUT_1521",
    ):
        ot, px, upg = live.plan(OrderType.MARKET, 48_000.0, sl_reason, False)
        assert ot == OrderType.MARKET and px == 48_000.0 and upg is False

    assert live.plan(OrderType.MARKET, 49_800.0, "SMART_TP_CLOSE_1M_NORMAL", True) == (
        OrderType.MARKET,
        49_800.0,
        False,
    )
    bt = LimitExitTracker(enabled=False)
    assert bt.plan(OrderType.MARKET, 49_800.0, "SMART_TP_CLOSE_1M_NORMAL", False) == (
        OrderType.MARKET,
        49_800.0,
        False,
    )


def _setup_executor(enabled: bool = True, broker: FakeBroker | None = None):
    t0 = datetime(2026, 12, 8, 9, 6, 0)
    strat = make_v4_strategy(mode="pessimistic", max_pos=2)
    b = broker or _RestingSellBroker()
    b.positions["000210"] = Position(
        "000210", 42, 48_750.0, 49_800.0, entry_dt=datetime(2026, 12, 8, 9, 4, 0)
    )
    clock = FakeClock(t0)
    ex = OrderExecutor(
        strat, b, clock, DailyRiskGuard(), limit_exit_tracker=LimitExitTracker(enabled=enabled)
    )
    return strat, b, clock, ex


def test_executor_tp_limit_timeout_partial_and_bar_dt_clock() -> None:
    strat, broker, clock, ex = _setup_executor(enabled=True)

    async def _run() -> None:
        # bar.dt is 09:05:00 while wall clock is 09:06:00 -> timeout anchors to clock.now()
        ret = await ex.submit_exit_order(
            "000210", 42, 49_800.0, "SMART_TP_CLOSE_1M_NORMAL", datetime(2026, 12, 8, 9, 5, 0)
        )
        assert ret is not None and ret.status == OrderStatus.PENDING
        assert broker.submitted_requests[0].order_type == OrderType.LIMIT
        assert broker.submitted_requests[0].price == 49_750.0

        # +1s later: must NOT prematurely cancel despite stale bar.dt (61s old)
        clock.sync_time(datetime(2026, 12, 8, 9, 6, 1))
        await ex.fallback_due_limit_exits(clock.now())
        assert len(broker.submitted_requests) == 1 and "000210" in strat._pending_sell_symbols

        # Partial fill of 10 shares leaves 32 remaining
        broker.positions["000210"].quantity = 32
        broker._callbacks[0](
            OrderEvent(
                order_id=ret.order_id,
                symbol="000210",
                side=OrderSide.SELL,
                status=OrderStatus.PARTIALLY_FILLED,
                filled_quantity=10,
                unfilled_quantity=32,
                filled_price=49_750.0,
                dt=clock.now(),
            )
        )
        await ex.drain_order_events()

        # +15s timeout -> cancel limit and submit MARKET for remaining 32 shares only
        clock.sync_time(datetime(2026, 12, 8, 9, 6, 15))
        await ex.fallback_due_limit_exits(clock.now())
        assert len(broker.submitted_requests) == 2
        fb_req = broker.submitted_requests[1]
        assert (
            fb_req.order_type == OrderType.MARKET
            and fb_req.quantity == 32
            and fb_req.tag == "SMART_TP_CLOSE_1M_NORMAL_MKT_FB"
        )

    asyncio.run(_run())


def test_executor_tp_limit_adverse_drop_already_filled_and_inconclusive_cancel() -> None:
    # 1. Immediate adverse drop (<= limit * 0.990) triggers fallback before 15s
    _, broker, clock, ex = _setup_executor(enabled=True)

    async def _run_adverse() -> None:
        await ex.submit_exit_order("000210", 42, 49_800.0, "SMART_TP_CLOSE_1M_NORMAL", clock.now())
        clock.sync_time(clock.now() + timedelta(seconds=2))
        await ex.fallback_due_limit_exits(clock.now(), symbol="000210", tick_price=49_200.0)
        assert (
            len(broker.submitted_requests) == 2
            and broker.submitted_requests[1].order_type == OrderType.MARKET
        )

    asyncio.run(_run_adverse())

    # 2. Cancel discovers position already filled -> no duplicate MARKET sell
    _, broker2, clock2, ex2 = _setup_executor(
        enabled=True, broker=_RestingSellBroker(cancel_as_already_filled=True)
    )

    async def _run_filled() -> None:
        await ex2.submit_exit_order(
            "000210", 42, 49_800.0, "REALTIME_TP_FALLBACK_STOP", clock2.now()
        )
        clock2.sync_time(clock2.now() + timedelta(seconds=16))
        await ex2.fallback_due_limit_exits(clock2.now())
        assert len(broker2.submitted_requests) == 1

    asyncio.run(_run_filled())

    # 3. Inconclusive cancel keeps _pending_sell_symbols -> no double-sell, retracks for retry
    _, broker3, clock3, ex3 = _setup_executor(
        enabled=True, broker=_RestingSellBroker(cancel_inconclusive=True)
    )

    async def _run_inconclusive() -> None:
        ret = await ex3.submit_exit_order(
            "000210", 42, 49_800.0, "SMART_STEP_UP_MATURED_EXIT", clock3.now()
        )
        clock3.sync_time(clock3.now() + timedelta(seconds=16))
        await ex3.fallback_due_limit_exits(clock3.now())
        assert (
            len(broker3.submitted_requests) == 1
            and ret is not None
            and ret.order_id in ex3._limit_exits._active
        )

    asyncio.run(_run_inconclusive())

    # 4. Backtest mode (enabled=False) sends immediate MARKET without limit upgrade
    _, broker4, clock4, ex4 = _setup_executor(enabled=False)
    asyncio.run(
        ex4.submit_exit_order("000210", 42, 49_800.0, "SMART_TP_CLOSE_1M_NORMAL", clock4.now())
    )
    assert broker4.submitted_requests[0].order_type == OrderType.MARKET
