"""Unit tests for adapters.sim.spot (aware KST, auction routing, capabilities, feed/broker)."""
from __future__ import annotations

import asyncio
from datetime import datetime
from zoneinfo import ZoneInfo

from adapters.sim.spot import SimClock, SimSpotBrokerAdapter, SimSpotRealtimeFeed
from core.models import (
    MinuteBar,
    OrderRequest,
    OrderSide,
    OrderStatus,
    OrderType,
    TickEvent,
)

KST = ZoneInfo("Asia/Seoul")


def test_sim_spot_broker_auction_entry_and_immediate_auction_exit() -> None:
    broker = SimSpotBrokerAdapter(initial_capital=10_000_000.0, supports_shorting=False)
    t_open = datetime(2026, 12, 1, 9, 0, tzinfo=KST)
    t_entry = datetime(2026, 12, 1, 15, 20, tzinfo=KST)
    t_close = datetime(2026, 12, 1, 15, 30, tzinfo=KST)
    t_next_open = datetime(2026, 12, 2, 9, 0, tzinfo=KST)

    async def _scenario() -> None:
        assert await broker.check_connectivity() == (True, "sim_spot ready")
        broker.on_tick(TickEvent(symbol="005930", dt=t_open, price=70000.0, volume=10))

        # 1) Closing auction ENTRY at 15:20 stays PENDING until 15:30 bar
        buy_req = OrderRequest(
            symbol="005930", side=OrderSide.BUY, quantity=10, order_type=OrderType.LIMIT,
            price=71000.0, exchange="KRX", is_auction=True, is_entry=True, reduce_only=False,
            created_at=t_entry, tag="ANCHOR_ENTRY",
        )
        pend = await broker.submit_order(buy_req)
        assert pend.status == OrderStatus.PENDING
        assert len(broker.get_pending_orders()) == 1

        # 15:30 bar fills closing auction entry
        broker.on_bar(MinuteBar(symbol="005930", dt=t_close, open=70000.0, high=70500.0, low=69900.0, close=70000.0, volume=1000))
        pos = broker.get_position("005930")
        assert pos is not None and pos.quantity == 10 and pos.entry_dt is not None and pos.entry_dt.tzinfo == KST

        # 2) Pre-open auction exit submitted at 08:50 (no limit) rests PENDING
        #    and fills at the regular-session open price on the 09:00 bar.
        sell_req = OrderRequest(
            symbol="005930", side=OrderSide.SELL, quantity=10, order_type=OrderType.MARKET,
            price=None, exchange="KRX", is_auction=True, is_entry=False, reduce_only=True,
            created_at=datetime(2026, 12, 2, 8, 50, tzinfo=KST), tag="KRX_0900_OPEN_EXIT",
        )
        pend_sell = await broker.submit_order(sell_req)
        assert pend_sell.status == OrderStatus.PENDING
        assert broker.get_position("005930") is not None
        broker.on_bar(MinuteBar(symbol="005930", dt=t_next_open, open=71500.0, high=71800.0, low=71400.0, close=71700.0, volume=5000))
        sold_rec = broker.get_completed_trades()
        assert len(sold_rec) == 1
        assert sold_rec[0].exit_price == 71500.0
        assert sold_rec[0].exit_reason == "KRX_0900_OPEN_EXIT"
        assert broker.get_position("005930") is None

        # 3) Short entry with `supports_shorting=False` must reject immediately even when `is_auction=True`
        short_req = OrderRequest(
            symbol="005930", side=OrderSide.SELL, quantity=5, order_type=OrderType.LIMIT,
            price=71000.0, exchange="KRX", is_auction=True, is_entry=True, reduce_only=False,
            created_at=t_entry,
        )
        rej = await broker.submit_order(short_req)
        assert rej.status == OrderStatus.REJECTED

    asyncio.run(_scenario())


def test_sim_clock_and_feed_aware_defaults() -> None:
    clk = SimClock()
    assert clk.now().tzinfo == KST
    feed = SimSpotRealtimeFeed()
    assert asyncio.run(feed.subscribe("005930", venue_hint={"is_nxt": True})) is True
    assert feed.active_symbols() == ["005930"]
