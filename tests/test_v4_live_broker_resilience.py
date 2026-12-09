"""
Unit & Resilience Tests for Korea Market v4 KIS Live Broker & OrderExecutor (Zero Network Calls).
Covers:
  - KRX tick rounding, no-retry on rt_cd=1, >=3 consecutive BUY rejection lockout.
  - SOR/KRX routing: MARKET exit bypasses SOR, Korean SOR rejection falls back once, balance error never retries.
  - Phase-2 timeout recovery, P1-6 known_order_ids filtering, and P1-8 whitespace-safe CCLD/balance parsing.
  - WS dedup, partial SELL net_pnl accumulation, and sync_open_orders explicit-0 cash reconciliation.
  - Deterministic in-flight WS full/partial fills on REST ack & P1-7 REST reject override.
  - Cancel org_no forwarding, open-order preservation, P0-3 partial zero-delta CANCELLED, and P1-5 SELL side.
  - OrderExecutor terminal event deduplication (risk_guard once + P2-12 post-FILLED partial ignored).
"""

from __future__ import annotations

import asyncio
from datetime import date, datetime
from typing import Any
from unittest.mock import MagicMock, patch

import pytest
import requests

from config.settings import Settings
from tests.fakes_v4 import FakeBroker, FakeClock, make_v4_strategy
from v4.adapters.kis.broker import KisLiveBrokerAdapter
from v4.adapters.kis.broker_orders import (
    _find_ccld_match,
    cancel_rest_order,
    inspect_ccld_order,
    is_already_cancelled_response,
    parse_ccld_pending_events,
)
from v4.adapters.kis.broker_state import reconcile_balance_state
from v4.adapters.kis.venue import KisVenueResolver
from v4.interfaces import IAuditSink
from v4.models import (
    EntrySignal,
    OrderEvent,
    OrderRequest,
    OrderSide,
    OrderStatus,
    OrderType,
    SessionSchedule,
)
from v4.order_executor import OrderExecutor
from v4.risk import DailyRiskGuard


class _RecordingAuditSink(IAuditSink):
    def __init__(self) -> None:
        self.events: list[dict[str, Any]] = []

    def emit(self, event_type: str, dt: datetime, symbol: str = "", **data: Any) -> None:
        self.events.append({"event": event_type, "dt": dt, "symbol": symbol, **data})

    def close(self) -> None:
        return None


def test_broker_tick_rounding_no_retry_and_lockout() -> None:
    client = MagicMock()
    client.order_cash_buy.return_value = {"rt_cd": "1", "msg1": "INSUFFICIENT_FUNDS"}
    broker = KisLiveBrokerAdapter(cfg=Settings(env="real"), client=client)

    async def _run() -> None:
        req = OrderRequest(
            symbol="005930",
            side=OrderSide.BUY,
            order_type=OrderType.LIMIT,
            quantity=10,
            price=50050.0,
        )
        for _ in range(3):
            ev = await broker.submit_order(req)
            assert ev.status == OrderStatus.REJECTED
        assert client.order_cash_buy.call_count == 3
        assert client.order_cash_buy.call_args[0][2] == 50000

        ev4 = await broker.submit_order(req)
        assert (
            ev4.status == OrderStatus.REJECTED
            and ev4.message == "BUY_LOCKOUT_CONSECUTIVE_REJECTIONS"
        )
        assert client.order_cash_buy.call_count == 3

    asyncio.run(_run())


def test_broker_sor_krx_routing_market_exit_and_balance_no_fallback() -> None:
    venue = KisVenueResolver({"005930"})

    # 1. Regular-session MARKET exit on NXT symbol routes to SOR; auction/non-NXT routes to KRX
    c_mkt = MagicMock()
    c_mkt.order_cash_sell.return_value = {
        "rt_cd": "0",
        "output": {"ODNO": "MKT1", "KRX_FWDG_ORD_ORGNO": "91252"},
    }
    b_mkt = KisLiveBrokerAdapter(cfg=Settings(env="real"), client=c_mkt, venue=venue)
    ev_mkt = asyncio.run(
        b_mkt.submit_order(
            OrderRequest(
                symbol="005930",
                side=OrderSide.SELL,
                order_type=OrderType.MARKET,
                quantity=5,
                price=50000.0,
            )
        )
    )
    assert ev_mkt.status == OrderStatus.PENDING and c_mkt.order_cash_sell.call_count == 1
    assert (
        c_mkt.order_cash_sell.call_args[0][3] == "01"
        and c_mkt.order_cash_sell.call_args[0][4] == "SOR"
    )
    assert b_mkt._order_exchanges["MKT1"] == "SOR"

    ev_auc = asyncio.run(
        b_mkt.submit_order(
            OrderRequest(
                symbol="005930",
                side=OrderSide.SELL,
                order_type=OrderType.MARKET,
                quantity=5,
                price=50000.0,
                is_auction=True,
            )
        )
    )
    assert ev_auc.status == OrderStatus.PENDING and c_mkt.order_cash_sell.call_args[0][4] == "KRX"

    # 2. Korean exchange/SOR rejection (both HTTP 200 and HTTP 500 JSON) falls back from SOR to KRX once
    c_fb = MagicMock()
    http_500 = requests.exceptions.HTTPError(
        "500 Server Error",
        response=MagicMock(
            status_code=500,
            json=MagicMock(
                return_value={
                    "rt_cd": "1",
                    "msg_cd": "APBK0999",
                    "msg1": "최선집행 거래소 주문불가 종목입니다",
                }
            ),
        ),
    )
    c_fb.order_cash_buy.side_effect = [
        {"rt_cd": "1", "msg_cd": "APBK0999", "msg1": "최선집행 거래소 주문불가 종목입니다"},
        {"rt_cd": "0", "output": {"ODNO": "KRX_FB1"}},
    ]
    c_fb.order_cash_sell.side_effect = [
        http_500,
        {"rt_cd": "0", "output": {"ODNO": "KRX_FB2"}},
    ]
    b_fb = KisLiveBrokerAdapter(cfg=Settings(env="real"), client=c_fb, venue=venue)
    ev_fb = asyncio.run(
        b_fb.submit_order(
            OrderRequest(
                symbol="005930",
                side=OrderSide.BUY,
                order_type=OrderType.LIMIT,
                quantity=2,
                price=50000.0,
            )
        )
    )
    ev_fb2 = asyncio.run(
        b_fb.submit_order(
            OrderRequest(
                symbol="005930",
                side=OrderSide.SELL,
                order_type=OrderType.MARKET,
                quantity=2,
                price=50000.0,
            )
        )
    )
    assert (
        ev_fb.status == OrderStatus.PENDING
        and ev_fb.order_id == "KRX_FB1"
        and b_fb._order_exchanges["KRX_FB1"] == "KRX"
    )
    assert [c[0][4] for c in c_fb.order_cash_buy.call_args_list] == ["SOR", "KRX"]
    assert (
        ev_fb2.status == OrderStatus.PENDING
        and ev_fb2.order_id == "KRX_FB2"
        and b_fb._order_exchanges["KRX_FB2"] == "KRX"
    )
    assert [c[0][4] for c in c_fb.order_cash_sell.call_args_list] == ["SOR", "KRX"]

    # 3. Balance error MUST NOT retry on KRX even if message mentions SOR
    c_bal = MagicMock()
    c_bal.order_cash_buy.return_value = {
        "rt_cd": "1",
        "msg_cd": "APBK0656",
        "msg1": "SOR 주문가능금액 부족(예수금 초과)",
    }
    b_bal = KisLiveBrokerAdapter(cfg=Settings(env="real"), client=c_bal, venue=venue)
    ev_bal = asyncio.run(
        b_bal.submit_order(
            OrderRequest(
                symbol="005930",
                side=OrderSide.BUY,
                order_type=OrderType.LIMIT,
                quantity=2,
                price=50000.0,
            )
        )
    )
    assert ev_bal.status == OrderStatus.REJECTED and c_bal.order_cash_buy.call_count == 1
    assert c_bal.order_cash_buy.call_args[0][4] == "SOR"


def test_broker_phase2_timeout_recovery_ccld_filter_and_whitespace_parsing() -> None:
    t0 = datetime(2026, 11, 30, 9, 10, 0)
    client = MagicMock()
    client.order_cash_buy.side_effect = requests.exceptions.Timeout("read timed out")
    client.inquire_daily_ccld.return_value = [
        {
            "odno": "ORD_P2",
            "pdno": "005930",
            "ord_qty": "10",
            "sll_buy_dvsn_cd": "02",
            "tot_ccld_qty": "10",
            "avg_prvs": "50000",
        }
    ]
    broker = KisLiveBrokerAdapter(cfg=Settings(env="real"), client=client, clock=FakeClock(t0))

    async def _run() -> None:
        with patch("v4.adapters.kis.broker_orders.asyncio.sleep", return_value=None):
            ev = await broker.submit_order(
                OrderRequest(
                    symbol="005930",
                    side=OrderSide.BUY,
                    order_type=OrderType.LIMIT,
                    quantity=10,
                    price=50000.0,
                )
            )
        assert (
            ev.status == OrderStatus.FILLED and ev.order_id == "ORD_P2" and ev.filled_quantity == 10
        )
        assert broker.get_position("005930").quantity == 10

    asyncio.run(_run())

    # P1-6: _find_ccld_match skips known_order_ids
    rows = [
        {"odno": "OLD1", "pdno": "005930", "ord_qty": "10", "sll_buy_dvsn_cd": "02"},
        {"odno": "NEW2", "pdno": "005930", "ord_qty": "10", "sll_buy_dvsn_cd": "02"},
    ]
    assert (
        _find_ccld_match(rows, "005930", 10, OrderSide.BUY, known_order_ids={"OLD1"})["odno"]
        == "NEW2"
    )
    assert _find_ccld_match(rows[:1], "005930", 10, OrderSide.BUY, known_order_ids={"OLD1"}) is None

    # P1-8: whitespace-only strings in KIS CCLD / balance payloads parse without ValueError
    ws_rows = [
        {
            "odno": "W1",
            "pdno": "005930",
            "ord_qty": "   ",
            "ord_unpr": "   ",
            "tot_ccld_qty": "   ",
            "avg_prvs": "   ",
            "rmn_qty": "   ",
        }
    ]
    assert parse_ccld_pending_events(ws_rows, t0) == []
    info = inspect_ccld_order(ws_rows, "W1")
    assert (
        info is not None
        and info["filled_qty"] == 0
        and info["filled_price"] == 0.0
        and info["rmn_qty"] is None
    )
    bal = reconcile_balance_state(
        {},
        {
            "holdings": [
                {"pdno": "005930", "hldg_qty": "   ", "pchs_avg_pric": "   ", "prpr": "   "}
            ],
            "summary": {"ord_psbl_cash": "   ", "dnca_tot_amt": "5000000", "tot_evlu_amt": "   "},
        },
        10_000_000.0,
        t0,
    )
    assert (
        bal.cash == pytest.approx(5_000_000.0)
        and bal.total_equity == pytest.approx(5_000_000.0)
        and bal.positions == {}
    )


def test_broker_ws_dedup_partial_sell_pnl_and_sync() -> None:
    client = MagicMock()
    client.order_cash_buy.return_value = {"rt_cd": "0", "output": {"ODNO": "B1"}}
    client.order_cash_sell.return_value = {"rt_cd": "0", "output": {"ODNO": "S1"}}
    client.order_cancel.return_value = {"rt_cd": "1", "msg1": "ALREADY_FILLED"}
    client.inquire_daily_ccld.return_value = [
        {"odno": "B1", "tot_ccld_qty": "10", "avg_prvs": "10000"}
    ]
    broker = KisLiveBrokerAdapter(
        cfg=Settings(env="real"), client=client, initial_capital=1_000_000.0
    )
    events: list[OrderEvent] = []
    broker.on_execution_event(events.append)

    async def _run() -> None:
        await broker.submit_order(
            OrderRequest("005930", OrderSide.BUY, OrderType.LIMIT, 10, 10000.0)
        )
        broker.handle_execution_notice(
            {"order_no": "B1", "symbol": "005930", "side": "BUY", "qty": 10, "price": 10000.0}
        )
        assert broker.get_position("005930").quantity == 10

        cancel_result = await broker.cancel_order("B1", symbol="005930")
        assert cancel_result is False
        assert broker.get_position("005930").quantity == 10

        await broker.submit_order(
            OrderRequest("005930", OrderSide.SELL, OrderType.LIMIT, 10, 10500.0)
        )
        broker.handle_execution_notice(
            {"order_no": "S1", "symbol": "005930", "side": "SELL", "qty": 4, "price": 10500.0}
        )
        assert events[-1].status == OrderStatus.PARTIALLY_FILLED
        broker.handle_execution_notice(
            {"order_no": "S1", "symbol": "005930", "side": "SELL", "qty": 6, "price": 10500.0}
        )
        final_ev = events[-1]
        assert final_ev.status == OrderStatus.FILLED and final_ev.cum_filled_quantity == 10
        assert final_ev.net_pnl == pytest.approx(
            sum(t.net_pnl for t in broker.get_completed_trades())
        )
        assert final_ev.net_pnl > 0.0

        client.get_balance.return_value = {
            "summary": {"dnca_tot_amt": "0", "tot_evlu_amt": "500000"},
            "holdings": [
                {"pdno": "000660", "hldg_qty": "5", "pchs_avg_pric": "100000", "prpr": "100000"}
            ],
        }
        client.inquire_daily_ccld.return_value = [
            {
                "odno": "P1",
                "pdno": "000660",
                "rmn_qty": "2",
                "ord_qty": "2",
                "ord_unpr": "99000",
                "sll_buy_dvsn_cd": "02",
            }
        ]
        open_evs = await broker.sync_open_orders()
        assert broker.get_balance().cash == 0.0 and broker.get_position("000660").quantity == 5
        assert len(open_evs) == 1 and open_evs[0].order_id == "P1"

    asyncio.run(_run())


def test_broker_inflight_ws_fills_on_rest_ack_and_rest_reject() -> None:
    """Deterministic in-flight WS race tests (full fill, partial fill, and P1-7 REST reject override)."""
    t0 = datetime(2026, 11, 30, 9, 10, 0)
    venue = KisVenueResolver({"005930"})

    # Case A: Full WS fill arrives while REST order_cash_buy is in-flight -> no zombie PENDING
    c_full = MagicMock()
    b_full = KisLiveBrokerAdapter(
        cfg=Settings(env="real"), client=c_full, clock=FakeClock(t0), venue=venue
    )
    ev_full_list: list[OrderEvent] = []
    b_full.on_execution_event(ev_full_list.append)

    def _buy_full(sym: str, qty: int, price: int, dvsn: str, excg: Any) -> dict[str, Any]:
        b_full.handle_execution_notice(
            {"order_no": "INF_FULL", "symbol": sym, "side": "BUY", "qty": qty, "price": 50000.0}
        )
        return {"rt_cd": "0", "output": {"ODNO": "INF_FULL", "KRX_FWDG_ORD_ORGNO": "91252"}}

    c_full.order_cash_buy.side_effect = _buy_full
    ev_full = asyncio.run(
        b_full.submit_order(
            OrderRequest("005930", OrderSide.BUY, OrderType.LIMIT, 10, 50000.0, created_at=t0)
        )
    )
    assert (
        ev_full.status == OrderStatus.FILLED
        and ev_full.order_id == "INF_FULL"
        and ev_full.cum_filled_quantity == 10
    )
    assert b_full.get_position("005930").quantity == 10 and b_full.get_pending_orders() == []
    assert len([e for e in ev_full_list if e.status == OrderStatus.FILLED]) == 1

    # Case B: Partial WS fill arrives while REST is in-flight -> PARTIALLY_FILLED, then remainder -> FILLED
    c_part = MagicMock()
    b_part = KisLiveBrokerAdapter(
        cfg=Settings(env="real"), client=c_part, clock=FakeClock(t0), venue=venue
    )
    ev_part_list: list[OrderEvent] = []
    b_part.on_execution_event(ev_part_list.append)

    def _buy_part(sym: str, qty: int, price: int, dvsn: str, excg: Any) -> dict[str, Any]:
        b_part.handle_execution_notice(
            {"order_no": "INF_PART", "symbol": sym, "side": "BUY", "qty": 4, "price": 50000.0}
        )
        return {"rt_cd": "0", "output": {"ODNO": "INF_PART", "KRX_FWDG_ORD_ORGNO": "91252"}}

    c_part.order_cash_buy.side_effect = _buy_part
    ev_part = asyncio.run(
        b_part.submit_order(
            OrderRequest("005930", OrderSide.BUY, OrderType.LIMIT, 10, 50000.0, created_at=t0)
        )
    )
    assert (
        ev_part.status == OrderStatus.PARTIALLY_FILLED
        and ev_part.cum_filled_quantity == 4
        and ev_part.unfilled_quantity == 6
    )
    assert [(o.order_id, o.unfilled_quantity) for o in b_part.get_pending_orders()] == [
        ("INF_PART", 6)
    ]

    b_part.handle_execution_notice(
        {"order_no": "INF_PART", "symbol": "005930", "side": "BUY", "qty": 6, "price": 50100.0}
    )
    assert b_part.get_position("005930").quantity == 10 and b_part.get_pending_orders() == []
    assert (
        ev_part_list[-1].status == OrderStatus.FILLED and ev_part_list[-1].cum_filled_quantity == 10
    )

    # Case C (P1-7): In-flight WS fill + REST failure promotes deferred WS fill instead of false REJECTED
    c_rej = MagicMock()
    b_rej = KisLiveBrokerAdapter(
        cfg=Settings(env="real"), client=c_rej, clock=FakeClock(t0), venue=venue
    )
    ev_rej_list: list[OrderEvent] = []
    b_rej.on_execution_event(ev_rej_list.append)

    def _buy_ws_then_reject(sym: str, qty: int, price: int, dvsn: str, excg: Any) -> dict[str, Any]:
        b_rej.handle_execution_notice(
            {"order_no": "WS99", "symbol": sym, "side": "BUY", "qty": str(qty), "price": "10000"}
        )
        return {"rt_cd": "1", "msg1": "TIMEOUT_REJECTED"}

    c_rej.order_cash_buy.side_effect = _buy_ws_then_reject
    ret = asyncio.run(
        b_rej.submit_order(
            OrderRequest("005930", OrderSide.BUY, OrderType.LIMIT, 5, 10000.0, created_at=t0)
        )
    )
    assert (
        ret.status == OrderStatus.FILLED
        and ret.order_id == "WS99"
        and ret.message == "WS_FILL_OVERRIDED_REST_REJECT"
    )
    assert b_rej._consecutive_buy_rejections.get("", 0) == 0 and all(
        e.status != OrderStatus.REJECTED for e in ev_rej_list
    )
    assert b_rej.get_position("005930").quantity == 5


def test_broker_cancel_org_no_sell_side_partial_zero_delta_and_open_preserve() -> None:
    t0 = datetime(2026, 11, 30, 9, 5, 0)
    client = MagicMock()
    broker = KisLiveBrokerAdapter(
        cfg=Settings(env="real"),
        client=client,
        clock=FakeClock(t0),
        venue=KisVenueResolver({"005930"}),
    )
    strat = make_v4_strategy(mode="pessimistic", max_pos=2)
    strat.on_day_open(t0.date(), session=SessionSchedule(t0.date()))
    executor = OrderExecutor(strat, broker, FakeClock(t0), DailyRiskGuard())
    events: list[OrderEvent] = []
    broker.on_execution_event(events.append)

    async def _run() -> None:
        # 1. Forward org_no + symbol and preserve open order when cancel fails & CCLD shows rmn>0 or raises
        client.order_cash_buy.return_value = {
            "rt_cd": "0",
            "output": {"ODNO": "ORD_ORG", "KRX_FWDG_ORD_ORGNO": "91252"},
        }
        client.order_cancel.return_value = {
            "rt_cd": "1",
            "msg_cd": "EGW00201",
            "msg1": "일시적 오류",
        }
        client.inquire_daily_ccld.return_value = [
            {
                "odno": "ORD_ORG",
                "pdno": "005930",
                "tot_ccld_qty": "0",
                "rmn_qty": "10",
                "avg_prvs": "0",
            }
        ]
        await broker.submit_order(
            OrderRequest("005930", OrderSide.BUY, OrderType.LIMIT, 10, 50000.0, created_at=t0)
        )
        cancel_result = await broker.cancel_order("ORD_ORG", symbol="005930")
        assert cancel_result is False
        assert client.order_cancel.call_args[0][:2] == ("ORD_ORG", "91252")
        assert client.order_cancel.call_args.kwargs.get("symbol") == "005930"
        assert [o.order_id for o in broker.get_pending_orders()] == ["ORD_ORG"]
        assert not any(e.status == OrderStatus.CANCELLED for e in events)

        client.inquire_daily_ccld.side_effect = RuntimeError("ccld timeout")
        cancel_result = await broker.cancel_order("ORD_ORG", symbol="005930")
        assert cancel_result is False
        assert [o.order_id for o in broker.get_pending_orders()] == ["ORD_ORG"]
        client.inquire_daily_ccld.side_effect = None

        # Clean up ORD_ORG via normal cancel
        client.order_cancel.return_value = {"rt_cd": "0"}
        cancel_result = await broker.cancel_order("ORD_ORG", symbol="005930")
        assert cancel_result is True

        # 2. P1-5: cancel_order preserves OrderSide.SELL even when order is only tracked in _order_sides
        client.order_cash_sell.return_value = {"rt_cd": "0", "output": {"ODNO": "S_ONLY"}}
        await broker.submit_order(
            OrderRequest("005930", OrderSide.SELL, OrderType.LIMIT, 5, 51000.0, created_at=t0)
        )
        broker._pending_orders.pop("S_ONLY", None)
        cancel_result = await broker.cancel_order("S_ONLY", symbol="005930")
        assert cancel_result is True
        assert events[-1].side == OrderSide.SELL and events[-1].status == OrderStatus.CANCELLED
        await executor.drain_order_events()

        # 3. P0-3: Partial fill via real submit + WS, then cancel rejected with rmn=0 & delta=0 -> emits CANCELLED & unblocks pending sets
        for oid, sym, side, pending_set in [
            ("B_PART", "005930", OrderSide.BUY, strat._pending_buy_symbols),
            ("S_PART", "000660", OrderSide.SELL, strat._pending_sell_symbols),
        ]:
            if side == OrderSide.BUY:
                client.order_cash_buy.return_value = {"rt_cd": "0", "output": {"ODNO": oid}}
                strat._daily_trade_count = 1
                strat._active_positions.add(sym)
            else:
                client.order_cash_sell.return_value = {"rt_cd": "0", "output": {"ODNO": oid}}
            pending_set.add(sym)
            await broker.submit_order(
                OrderRequest(sym, side, OrderType.LIMIT, 10, 10000.0, created_at=t0)
            )
            broker.handle_execution_notice(
                {"order_no": oid, "symbol": sym, "side": side.value, "qty": 4, "price": 10000.0}
            )
            await executor.drain_order_events()

            client.order_cancel.return_value = {
                "rt_cd": "1",
                "msg_cd": "APBK0341",
                "msg1": "취소가능수량이 없습니다",
            }
            client.inquire_daily_ccld.return_value = [
                {
                    "odno": oid,
                    "pdno": sym,
                    "ord_qty": "10",
                    "tot_ccld_qty": "4",
                    "avg_prvs": "10000",
                    "rmn_qty": "0",
                }
            ]
            cancel_result = await broker.cancel_order(oid, symbol=sym)
            assert cancel_result is False
            await executor.drain_order_events()
            ev = events[-1]
            assert ev.status == OrderStatus.CANCELLED and ev.side == side
            assert (
                ev.message == "CANCELLED_PARTIAL_CONFIRMED_BY_CCLD" and ev.cum_filled_quantity == 4
            )
            assert sym not in pending_set

        assert broker.get_pending_orders() == [] and strat._daily_trade_count == 1

    asyncio.run(_run())


def test_order_executor_terminal_event_deduplication() -> None:
    """Defense-in-depth: terminal OrderEvent is processed once; duplicate FILLED & post-FILLED PARTIALLY_FILLED ignored."""
    trade_day, now_dt = date(2026, 11, 30), datetime(2026, 11, 30, 9, 10, 0)
    strat = make_v4_strategy(mode="pessimistic", max_pos=2)
    strat.on_day_open(trade_day, session=SessionSchedule(trade_day), cash=10_000_000.0)
    broker, audit = FakeBroker(), _RecordingAuditSink()
    risk_guard = DailyRiskGuard(max_daily_loss=500_000.0, max_consecutive_losses=2)
    risk_guard.on_day_open(trade_day)
    executor = OrderExecutor(strat, broker, FakeClock(now_dt), risk_guard, audit_sink=audit)

    ws_fill = OrderEvent(
        "S_P2",
        "005930",
        OrderSide.SELL,
        OrderStatus.FILLED,
        filled_price=49000.0,
        filled_quantity=10,
        cum_filled_quantity=10,
        net_pnl=-50_000.0,
        dt=now_dt,
        message="WS_EXECUTION_FILLED",
    )
    p2_dup = OrderEvent(
        "S_P2",
        "005930",
        OrderSide.SELL,
        OrderStatus.FILLED,
        filled_price=49000.0,
        filled_quantity=10,
        cum_filled_quantity=10,
        net_pnl=-50_000.0,
        dt=now_dt,
        message="PHASE2_ALREADY_FILLED",
    )
    late_partial = OrderEvent(
        "S_P2",
        "005930",
        OrderSide.SELL,
        OrderStatus.PARTIALLY_FILLED,
        filled_price=49000.0,
        filled_quantity=4,
        cum_filled_quantity=4,
        dt=now_dt,
    )

    async def _fake_submit(req: OrderRequest) -> OrderEvent:
        return p2_dup

    broker.submit_order = _fake_submit  # type: ignore[method-assign]

    async def _run() -> None:
        broker.emit(ws_fill)
        await executor.drain_order_events()
        await executor.submit_exit_order("005930", 10, 49000.0, "SL_PHASE2", now_dt)
        broker.emit(p2_dup)
        broker.emit(late_partial)  # P2-12: post-FILLED partial ignored
        await executor.drain_order_events()

    asyncio.run(_run())

    assert risk_guard._daily_realized_pnl == pytest.approx(-50_000.0)
    assert risk_guard._consecutive_losses == 1 and risk_guard.is_circuit_broken is False
    order_audits = [e for e in audit.events if e["event"] == "ORDER_EVENT"]
    assert len(order_audits) == 1 and order_audits[0]["status"] == "FILLED"


def test_cancel_rest_order_surfaces_http_500_json_body(caplog: pytest.LogCaptureFixture) -> None:
    """Verify HTTP 500 JSON error details (msg_cd/msg1) are logged and returned in resp."""
    mock_resp = MagicMock()
    mock_resp.json.return_value = {
        "rt_cd": "1",
        "msg_cd": "APBK0341",
        "msg1": "정정취소 가능수량이 없습니다.",
    }
    http_err = requests.exceptions.HTTPError(
        "500 Server Error: Internal Server Error", response=mock_resp
    )

    client = MagicMock()
    client.order_cancel.side_effect = http_err
    client.inquire_daily_ccld.return_value = []

    with caplog.at_level("WARNING"):
        ok, resp, ccld_ok, info = asyncio.run(
            cancel_rest_order(client, "0000002900", "91252", "005930", exchange="NXT")
        )

    assert ok is False
    assert ccld_ok is True
    assert info is None
    assert resp["msg_cd"] == "APBK0341"
    assert is_already_cancelled_response(resp) is True
    assert "APBK0341" in caplog.text


def test_per_strategy_buy_lockout_isolation_and_balance_reconcile_min_cash() -> None:
    """12-09 regression: all_weather 3x BUY reject must not lock out anchor_overnight; cash uses min(prvs, dnca)."""
    client = MagicMock()
    client.order_cash_buy.side_effect = [
        {"rt_cd": "7", "msg_cd": "APBK0952", "msg1": "주문가능금액을 초과 했습니다"},
        {"rt_cd": "7", "msg_cd": "APBK0952", "msg1": "주문가능금액을 초과 했습니다"},
        {"rt_cd": "7", "msg_cd": "APBK0952", "msg1": "주문가능금액을 초과 했습니다"},
        {"rt_cd": "0", "output": {"ODNO": "ANCHOR_1"}},
    ]
    client.get_balance.return_value = {
        "holdings": [],
        "summary": {
            "prvs_rcdl_excc_amt": "4345315",
            "dnca_tot_amt": "4210663",
            "tot_evlu_amt": "4345315",
        },
    }
    client.inquire_psbl_order.return_value = {"ord_psbl_cash": "4122376"}
    broker = KisLiveBrokerAdapter(cfg=Settings(env="real"), client=client)

    async def _run() -> None:
        aw_req = OrderRequest(
            "430690", OrderSide.BUY, OrderType.LIMIT, 362, price=5830.0, strategy_id="all_weather"
        )
        for _ in range(3):
            ev = await broker.submit_order(aw_req)
            assert ev.status == OrderStatus.REJECTED
        ev4 = await broker.submit_order(aw_req)
        assert (
            ev4.status == OrderStatus.REJECTED
            and ev4.message == "BUY_LOCKOUT_CONSECUTIVE_REJECTIONS"
        )

        # Separate strategy_id ("anchor_overnight") must NOT be locked out
        ao_req = OrderRequest(
            "012330",
            OrderSide.BUY,
            OrderType.LIMIT,
            9,
            price=380500.0,
            is_auction=True,
            strategy_id="anchor_overnight",
        )
        ao_ev = await broker.submit_order(ao_req)
        assert ao_ev.status == OrderStatus.PENDING and ao_ev.order_id == "ANCHOR_1"

    asyncio.run(_run())
    assert broker.get_balance().cash == pytest.approx(4_122_376.0)


def test_composite_balance_rejection_locks_symbol_without_retry_spam() -> None:
    """12-09 regression: a single balance rejection locks that symbol immediately and refreshes effective capital."""
    strat = make_v4_strategy(mode="pessimistic", max_pos=2)
    strat.on_day_open(date(2026, 12, 9), cash=4_210_663.0)
    broker = FakeBroker(initial_capital=2_000_000.0)
    ex = OrderExecutor(strat, broker, FakeClock(datetime(2026, 12, 9, 9, 3, 26)), DailyRiskGuard())

    rej = OrderEvent(
        "R1",
        "430690",
        OrderSide.BUY,
        OrderStatus.REJECTED,
        dt=datetime(2026, 12, 9, 9, 3, 26),
        message="주문가능금액을 초과 했습니다",
    )
    strat._daily_trade_count = 1
    strat._pending_ref_bars["430690"] = {"open": 5560.0}
    ex._process_order_event(rej)

    assert strat._daily_trade_count == 0
    assert strat.is_locked_out("430690") is True
    assert strat.effective_capital == pytest.approx(2_000_000.0 * 0.995)


def test_reconcile_balance_state_orderable_sizing_basis() -> None:
    """Cash stays ord_psbl_cash; sizing_cash prefers the psbl-derived orderable basis."""
    t0 = datetime(2026, 12, 10, 15, 40, 0)
    bal = reconcile_balance_state(
        {},
        {
            "holdings": [],
            "summary": {"ord_psbl_cash": "762151", "dnca_tot_amt": "9999999"},
        },
        10_000_000.0,
        t0,
        orderable_cash=4_285_142.0,
    )
    assert bal.cash == pytest.approx(762_151.0)
    assert bal.orderable_cash == pytest.approx(4_285_142.0)
    assert bal.sizing_cash == pytest.approx(4_285_142.0)

    bal_fallback = reconcile_balance_state(
        {},
        {"holdings": [], "summary": {"ord_psbl_cash": "762151"}},
        10_000_000.0,
        t0,
    )
    assert bal_fallback.orderable_cash is None
    assert bal_fallback.sizing_cash == pytest.approx(bal_fallback.cash)


def test_refresh_balance_merges_nrcvb_buy_amt_into_sizing_basis() -> None:
    """_refresh_balance: cash=ord_psbl_cash, sizing=nrcvb_buy_amt (max fallback, else cash)."""
    t0 = datetime(2026, 12, 10, 15, 40, 0)

    async def _refresh(psbl: dict[str, Any]) -> KisLiveBrokerAdapter:
        client = MagicMock()
        client.get_balance.return_value = {
            "holdings": [],
            "summary": {"dnca_tot_amt": "762151", "tot_evlu_amt": "4345315"},
        }
        client.inquire_psbl_order.return_value = psbl
        broker = KisLiveBrokerAdapter(cfg=Settings(env="real"), client=client, clock=FakeClock(t0))
        await broker._refresh_balance(t0)
        return broker

    # Both present (different values) -> no-margin nrcvb_buy_amt wins; max_buy_amt
    # (margin-assuming) is fallback-only. Cash stays ord_psbl_cash.
    b_both = asyncio.run(
        _refresh(
            {
                "ord_psbl_cash": "762151",
                "nrcvb_buy_amt": "3000000",
                "max_buy_amt": "4285142",
            }
        )
    )
    assert b_both.get_balance().cash == pytest.approx(762_151.0)
    assert b_both.get_balance().orderable_cash == pytest.approx(3_000_000.0)
    assert b_both.get_balance().sizing_cash == pytest.approx(3_000_000.0)

    # nrcvb blank/missing/unparseable + max present -> fallback to max_buy_amt.
    for psbl in (
        {"ord_psbl_cash": "762151", "nrcvb_buy_amt": "", "max_buy_amt": "4285142"},
        {"ord_psbl_cash": "762151", "max_buy_amt": "4285142"},
        {"ord_psbl_cash": "762151", "nrcvb_buy_amt": "N/A", "max_buy_amt": "4285142"},
    ):
        b_max = asyncio.run(_refresh(psbl))
        assert b_max.get_balance().sizing_cash == pytest.approx(4_285_142.0)

    # Only nrcvb_buy_amt present -> sizing uses nrcvb_buy_amt.
    b_nrcvb = asyncio.run(_refresh({"ord_psbl_cash": "762151", "nrcvb_buy_amt": "3000000"}))
    assert b_nrcvb.get_balance().sizing_cash == pytest.approx(3_000_000.0)

    # Neither max field present (blank counts as missing) -> sizing falls back to cash.
    b_none = asyncio.run(
        _refresh({"ord_psbl_cash": "762151", "max_buy_amt": "", "nrcvb_buy_amt": "  "})
    )
    assert b_none.get_balance().orderable_cash is None
    assert b_none.get_balance().sizing_cash == pytest.approx(762_151.0)


def test_order_executor_entry_caps_by_sizing_cash_minus_reserved() -> None:
    """submit_entry_order hard cap: avail = sizing_cash - reserved buy notional."""
    trade_day, now_dt = date(2026, 12, 10), datetime(2026, 12, 10, 9, 10, 0)
    strat = make_v4_strategy(mode="pessimistic", max_pos=2)
    strat.on_day_open(trade_day, session=SessionSchedule(trade_day), cash=10_000_000.0)
    broker = FakeBroker(initial_capital=762_151.0)
    broker.cash = 762_151.0
    # Inject an orderable basis via get_balance (FakeBroker defaults orderable=None).
    _orig_get_balance = broker.get_balance

    def _get_balance_with_orderable() -> Any:
        bal = _orig_get_balance()
        bal.orderable_cash = 4_285_142.0
        return bal

    broker.get_balance = _get_balance_with_orderable  # type: ignore[method-assign]
    ex = OrderExecutor(strat, broker, FakeClock(now_dt), DailyRiskGuard())

    sig = EntrySignal(
        symbol="005930",
        dt=now_dt,
        trigger_price=50_000.0,
        collar_cap_price=50_500.0,
        metadata={},
    )
    pos = asyncio.run(ex.submit_entry_order("005930", None, sig))
    assert pos is not None and pos.quantity > 0
    assert broker.submitted_requests[-1].quantity == pos.quantity
    # Sized off max orderable (4,285,142), not deposit cash (762,151): at 50,500
    # KRW the deposit-cash cap alone would allow 15 shares, the slot notional
    # (5,000,000) would allow 98, so the binding constraint is the orderable
    # avail cap: floor(4,285,142 * 0.995 / 50,500) = 84 shares.
    assert pos.quantity == 84
