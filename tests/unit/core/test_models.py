"""Unit tests for v4/core/models/* (100% line + branch coverage)."""
from __future__ import annotations

from datetime import date, datetime, time

from v4.core.assets import Currency
from v4.core.models import (
    AccountBalance,
    BarCloseEvent,
    ConditionCandidate,
    EntryIntent,
    EntrySignal,
    ExitIntent,
    ExitSignal,
    FuturesContext,
    HoldAction,
    IntradaySnapshot,
    MinuteBar,
    MinutePulseEvent,
    OrderEvent,
    OrderRequest,
    OrderSide,
    OrderStatus,
    OrderType,
    Position,
    RemotePositionSummary,
    ScreenerCandidate,
    SessionSchedule,
    SymbolFeatures,
    TickEvent,
    TradeGroup,
    TradeRecord,
    UpdateStopAction,
    VectorizedSignalBatch,
)


def test_market_events_and_session_schedule() -> None:
    sched_kr = SessionSchedule(trade_date=date(2026, 12, 8))
    assert sched_kr.bars_per_session() == 390
    sched_cme = SessionSchedule(
        trade_date=date(2026, 12, 8),
        market_open_time=time(18, 0),
        market_close_time=time(17, 0),
        timezone="US/Eastern",
        crosses_midnight=True,
    )
    assert sched_cme.bars_per_session() == 1380

    dt = datetime(2026, 12, 8, 9, 1)
    bar = MinuteBar("005930", dt, 50_000.0, 50_500.0, 49_900.0, 50_200.0, 100)
    assert bar.time == time(9, 1) and bar.date == date(2026, 12, 8)

    pulse = MinutePulseEvent(dt=dt)
    assert pulse.time == time(9, 1) and pulse.date == date(2026, 12, 8)

    t1 = TickEvent(
        symbol="005930",
        dt=dt,
        price=50_100.0,
        volume=10,
        regular_day_open=50_000.0,
        regular_day_low=49_800.0,
        raw_day_low=48_000.0,
    )
    assert t1.day_open == 50_000.0 and t1.day_low == 49_800.0
    assert t1.time == time(9, 1) and t1.date == date(2026, 12, 8)

    t2 = TickEvent(symbol="005930", dt=dt, price=50_100.0, volume=10, day_open=50_050.0, regular_day_open=50_000.0)
    assert t2.day_open == 50_050.0 and t2.day_low == 0.0

    t3 = TickEvent(symbol="005930", dt=dt, price=50_100.0, volume=10)
    assert t3.day_open == 0.0

    bc = BarCloseEvent("005930", dt, bar, is_backfill=True)
    assert bc.is_backfill is True and bc.time == time(9, 1) and bc.date == date(2026, 12, 8)

    _ = SymbolFeatures("005930", 0.02, 1e10, venue_metadata={"nxt": True})
    _ = ScreenerCandidate("005930")
    _ = ConditionCandidate("005930")
    _ = IntradaySnapshot("005930", dt, 50_000.0, 49_900.0, 50_500.0, 50_200.0, 1e9, 1000)


def test_orders_positions_groups_and_remote_summary() -> None:
    dt = datetime(2026, 12, 8, 9, 5)
    sig_e = EntrySignal("005930", dt, 52_000.0, 52_300.0)
    sig_x = ExitSignal("005930", dt, side=OrderSide.SELL)
    req = OrderRequest("005930", OrderSide.BUY, OrderType.LIMIT, 10, price=52_000.0, oco_group="g1")
    ev = OrderEvent("o1", "005930", OrderSide.BUY, OrderStatus.FILLED, is_entry=True, reduce_only=False)
    assert sig_e.side == OrderSide.BUY and sig_x.side == OrderSide.SELL and req.oco_group == "g1" and ev.is_entry

    p_zero = Position("005930")
    assert p_zero.return_pct == 0.0
    p_cur_only = Position("005930", current_price=100.0)
    assert p_cur_only.high_water_mark == 100.0 and p_cur_only.low_water_mark == 100.0
    p_long = Position("NQ", quantity=1, avg_price=20_000.0, current_price=20_200.0, high_water_mark=20_300.0, low_water_mark=19_900.0)
    assert p_long.return_pct == 0.01

    tg = TradeGroup(
        group_id="grp-1",
        strategy_id="nq",
        engine="E1",
        direction=1,
        entry_dt=dt,
        entry_price=20_000.0,
        tp_price=20_100.0,
        init_sl=19_950.0,
        local_sl=19_950.0,
        sl_dist=50.0,
        max_hold=60,
        eod_time="15:54",
        leg_contracts={"NQ": "202612", "MNQ": "202612"},
    )
    assert tg.leg_contracts["NQ"] == "202612"

    bal = AccountBalance(total_equity=1000.0, cash=1000.0, currency=Currency.USD)
    tr = TradeRecord(1, "NQ", dt, dt, 20_000.0, 20_100.0, 1, "LONG", 2000.0, 1995.0, 0.005, 60.0, "TP", currency=Currency.USD)
    assert bal.currency == Currency.USD and tr.currency == Currency.USD

    rps = RemotePositionSummary(query_ok=True, long_qty={"NQ": 2}, short_qty={"ES": 1})
    assert rps.qty_for_direction("NQ", 1) == 2
    assert rps.qty_for_direction("ES", -1) == 1
    assert rps.opposite_qty_for_direction("NQ", 1) == 0
    assert rps.opposite_qty_for_direction("ES", 1) == 1

    ctx = FuturesContext("2026-12-08", 5, {"E1": 0}, 0.0, False)
    intent = EntryIntent("E1", 1, 20.0, 30.0, 45, "15:54")
    _ = (HoldAction(), UpdateStopAction(20_010.0), ExitIntent("TP"), VectorizedSignalBatch((0,), (intent,)), ctx)
