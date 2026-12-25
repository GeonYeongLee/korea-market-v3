"""Lean, high-signal tests for `open_panic_mr` (factory/audit, auction broker, causal screeners, stale-buy guard)."""

from __future__ import annotations

import argparse
import asyncio
from datetime import date, datetime, time
from unittest.mock import MagicMock

import pandas as pd
import pytest

from audit.universal_auditor import UniversalStrategyAuditor
from core.dynamic_features import DynamicFeatureProvider
from v4.adapters.backtest.broker import BacktestBrokerAdapter
from v4.adapters.backtest.feature_loader import populate_features_and_prev_closes
from v4.adapters.backtest.parquet_loader import CurrentDayStore, DayBarIndex
from v4.adapters.backtest.screener import BacktestScreenerAdapter
from v4.adapters.kis.market_data import KisMarketDataAdapter
from v4.adapters.kis.screener import KisScreenerAdapter
from v4.models import (
    EntrySignal,
    MinuteBar,
    OrderEvent,
    OrderRequest,
    OrderSide,
    OrderStatus,
    OrderType,
    Position,
    SymbolFeatures,
    TickEvent,
)
from v4.order_executor import OrderExecutor
from v4.portfolio_coordinator import ScopedBrokerAdapter
from v4.risk import DailyRiskGuard
from v4.strategy.factory import build_v4_strategies


def _make_args(strategy: str) -> argparse.Namespace:
    return argparse.Namespace(strategy=strategy, capital=10_000_000.0)


def test_factory_and_universal_auditor_pass() -> None:
    auditor = UniversalStrategyAuditor()
    single = build_v4_strategies(_make_args("open_panic_mr"), "pessimistic")
    assert [s.strategy_id for s in single] == ["open_panic_mr"]
    rep = auditor.audit(single[0])
    assert rep.passed and rep.total_checks == 8

    combo = build_v4_strategies(_make_args("intraday_combined"), "pessimistic")
    assert [s.strategy_id for s in combo] == ["open_panic_mr", "day2_gapdown"]
    assert all(auditor.audit(s).passed for s in combo)

    all_strats = build_v4_strategies(_make_args("all"), "pessimistic")
    assert [s.strategy_id for s in all_strats] == [
        "anchor_overnight",
        "nxt_pm_panic_mr",
        "open_panic_mr",
        "krx_open_panic_mr",
        "day2_gapdown",
    ]
    assert all(auditor.audit(s).passed for s in all_strats)


def test_all_profile_cross_strategy_cash_and_symbol_guard() -> None:
    async def _run() -> None:
        # 25M accumulated cash, fixed 10M simple-interest budget, anchor holds 1 slot (~5M)
        root_broker = BacktestBrokerAdapter(initial_capital=25_000_000.0)
        root_broker.positions["005930"] = Position(
            symbol="005930",
            quantity=100,
            avg_price=50_000.0,
            current_price=50_000.0,
            high_water_mark=50_000.0,
            low_water_mark=50_000.0,
            entry_dt=datetime(2026, 3, 4, 15, 20, 0),
            strategy_id="anchor_overnight",
        )
        scoped = ScopedBrokerAdapter(root_broker, strategy_id="open_panic_mr", drive_mtm=False)
        strat = build_v4_strategies(_make_args("open_panic_mr"), "pessimistic")[0]
        strat.on_day_open(date(2026, 3, 5), cash=25_000_000.0)
        clock = MagicMock()
        clock.now.return_value = datetime(2026, 3, 5, 8, 59, 0)
        executor = OrderExecutor(
            strategy=strat,
            broker=scoped,
            clock=clock,
            risk_guard=DailyRiskGuard.for_strategy(strat),
            audit_sink=MagicMock(),
        )
        sig1 = EntrySignal(
            symbol="004090",
            dt=datetime(2026, 3, 5, 8, 59, 0),
            trigger_price=20_000.0,
            collar_cap_price=20_300.0,
            reason="OPEN_PANIC_MR_OPEN_AUCTION",
            order_type=OrderType.LIMIT,
            exchange="KRX",
            is_auction=True,
            strategy_id="open_panic_mr",
            metadata={"slot_notional_override": 5_000_000.0},
        )
        sig2 = EntrySignal(
            symbol="024060",
            dt=datetime(2026, 3, 5, 8, 59, 0),
            trigger_price=20_000.0,
            collar_cap_price=20_300.0,
            reason="OPEN_PANIC_MR_OPEN_AUCTION",
            order_type=OrderType.LIMIT,
            exchange="KRX",
            is_auction=True,
            strategy_id="open_panic_mr",
            metadata={"slot_notional_override": 5_000_000.0},
        )
        # Slot 1 fits inside remaining 5M fixed budget; Slot 2 must be skipped (< 0.5 * slot)
        await executor.submit_entry_order("004090", None, sig1)
        await executor.submit_entry_order("024060", None, sig2)
        pending = root_broker.get_pending_orders()
        assert [o.symbol for o in pending] == ["004090"]

        # When anchor holds 2 slots (~10M), open_panic_mr must skip completely
        root_broker.positions["000660"] = Position(
            symbol="000660",
            quantity=100,
            avg_price=50_000.0,
            current_price=50_000.0,
            high_water_mark=50_000.0,
            low_water_mark=50_000.0,
            entry_dt=datetime(2026, 3, 4, 15, 20, 0),
            strategy_id="anchor_overnight",
        )
        executor.reset_day()
        await executor.submit_entry_order("035420", None, sig2)
        assert [o.symbol for o in root_broker.get_pending_orders()] == ["004090"]

    asyncio.run(_run())


def test_backtest_broker_open_auction_buy_fill_collar_and_close_isolation() -> None:
    async def _run() -> None:
        broker = BacktestBrokerAdapter(initial_capital=10_000_000.0, auction_slippage_rate=0.0)
        events: list[OrderEvent] = []
        broker.on_execution_event(events.append)

        # 1. Normal fill at 09:00 open price (collar cap >= open)
        r_ok = OrderRequest(
            symbol="004090", side=OrderSide.BUY, order_type=OrderType.LIMIT,
            quantity=100, price=18_500.0, tag="OPEN_PANIC_MR_OPEN_AUCTION",
            created_at=datetime(2026, 3, 5, 8, 59, 0), exchange="KRX", is_auction=True,
        )
        ev_ok = await broker.submit_order(r_ok)
        assert ev_ok.status == OrderStatus.PENDING and ev_ok.message == "PENDING_OPEN_AUCTION"

        # 2. Collar exceeded cancels cleanly
        r_cap = OrderRequest(
            symbol="024060", side=OrderSide.BUY, order_type=OrderType.LIMIT,
            quantity=100, price=18_000.0, tag="OPEN_PANIC_MR_OPEN_AUCTION",
            created_at=datetime(2026, 3, 5, 8, 59, 0), exchange="KRX", is_auction=True,
        )
        await broker.submit_order(r_cap)

        # 3. 15:30 closing-auction bar must NEVER fill a morning PENDING_OPEN_AUCTION BUY
        r_late = OrderRequest(
            symbol="000440", side=OrderSide.BUY, order_type=OrderType.LIMIT,
            quantity=10, price=50_000.0, tag="OPEN_PANIC_MR_OPEN_AUCTION",
            created_at=datetime(2026, 3, 5, 8, 59, 0), exchange="KRX", is_auction=True,
        )
        await broker.submit_order(r_late)
        broker.on_bar(
            MinuteBar("000440", datetime(2026, 3, 5, 15, 30, 0), 40_000.0, 41_000.0, 39_000.0, 40_500.0, 100)
        )
        assert broker.get_position("000440") is None

        # Now trigger 09:00 open via tick & bar
        broker.on_tick(
            TickEvent("004090", datetime(2026, 3, 5, 9, 0, 1), 18_200.0, 50, day_open=18_200.0, krx_day_open=18_200.0)
        )
        pos = broker.get_position("004090")
        assert pos is not None and pos.quantity == 100 and pos.avg_price == 18_200.0

        broker.on_bar(
            MinuteBar("024060", datetime(2026, 3, 5, 9, 0, 0), 18_500.0, 19_000.0, 18_000.0, 18_700.0, 100)
        )
        assert broker.get_position("024060") is None
        assert any(
            e.symbol == "024060" and e.status == OrderStatus.CANCELLED and e.message == "COLLAR_CAP_EXCEEDED"
            for e in events
        )

    asyncio.run(_run())


def test_backtest_preopen_screener_exposes_open_only_and_causal_p4d() -> None:
    async def _run() -> None:
        # Verify causal prev_4d_ret = (close[t-1] / close[t-5] - 1) * 100
        rows = [
            {"date": f"2026-03-0{i}", "symbol": "004090", "high": c, "low": c, "close": c, "prev_close": c, "turnover": 10e9, "adto20": 10e9}
            for i, c in enumerate([100.0, 95.0, 90.0, 88.0, 80.0, 999.0], start=1)
        ]
        fp = DynamicFeatureProvider()
        pcs: dict[str, dict[str, float]] = {}
        p4d: dict[str, dict[str, float]] = {}
        populate_features_and_prev_closes(pd.DataFrame(rows), fp, pcs, prev_4d_ret_by_date=p4d)
        # On 2026-03-06: close[t-1]=80, close[t-5]=100 -> -20.0% (ignores 999.0 on t)
        assert p4d["2026-03-06"]["004090"] == pytest.approx(-20.0)

        d = date(2026, 3, 6)
        dt_open = datetime(2026, 3, 6, 9, 0, 0)
        day_idx = DayBarIndex(
            trade_date=d,
            dts=[dt_open],
            syms=["004090"],
            opens=[18_000.0],
            highs=[22_000.0],
            lows=[16_000.0],
            closes=[21_500.0],
            vols=[1000],
            tos=[18_000_000.0],
            cum_tos=[18_000_000.0],
            is_pms=[False],
            sorted_minutes=[dt_open],
            minute_slices={dt_open: (0, 1)},
            market_open_time=time(9, 0),
            market_close_time=time(15, 30),
        )
        store = CurrentDayStore()
        store._date = d
        store._index = day_idx
        mdata = MagicMock()
        mdata.data_dir = "."

        async def _pcs(_d: date) -> dict[str, float]:
            return {"004090": 20_000.0}

        async def _feats(_d: date) -> dict[str, SymbolFeatures]:
            return {
                "004090": SymbolFeatures(
                    symbol="004090", prior_atr20_pct=0.05, prior_adto20=10e9,
                    prev_close=20_000.0, prev_4d_ret=-20.0,
                )
            }

        mdata.get_prev_closes = _pcs
        mdata.get_symbol_features = _feats
        screener = BacktestScreenerAdapter(store, mdata, data_dir=".")
        cands = await screener.scan_universe(datetime(2026, 3, 6, 8, 59, 0), extra_symbols={"004090"})
        assert len(cands) == 1
        c = cands[0]
        assert (c.day_open, c.day_high, c.day_low, c.current_price) == (18_000.0,) * 4
        assert c.metadata["prev_4d_ret"] == -20.0 and c.metadata["prior_adto20"] == 10e9

    asyncio.run(_run())


def test_kis_preopen_screener_and_market_data_staleness_guard() -> None:
    async def _run() -> None:
        client = MagicMock()
        client.get_expected_open_price.return_value = {
            "antc_cnpr": "18200",
            "antc_cntg_vrss": "1800",  # unsigned; sign="5" (하락) must negate -> prev_close=20,000
            "antc_cntg_vrss_sign": "5",
            "antc_vol": "5000",
        }
        mdata = MagicMock()
        mdata.venue = MagicMock(is_nxt=MagicMock(return_value=False))

        async def _pcs(_d: date) -> dict[str, float]:
            return {}

        async def _feats(_d: date) -> dict[str, SymbolFeatures]:
            return {
                "004090": SymbolFeatures(
                    symbol="004090", prior_atr20_pct=0.05, prior_adto20=8e9,
                    prev_close=0.0, prev_4d_ret=-15.5,
                )
            }

        mdata.get_prev_closes = _pcs
        mdata.get_symbol_features = _feats
        screener = KisScreenerAdapter(client=client, market_data=mdata, venue=mdata.venue)
        cands = await screener.scan_universe(datetime(2026, 3, 6, 8, 59, 0), extra_symbols={"004090"})
        client.get_volume_rank.assert_not_called()
        client.get_expected_open_price.assert_called_once_with("004090", "J")
        assert len(cands) == 1
        assert cands[0].prev_close == 20_000.0 and cands[0].day_open == 18_200.0
        assert cands[0].metadata["prev_4d_ret"] == -15.5

        # Explicit output2.stck_sdpr takes priority when present
        client.get_expected_open_price.return_value = {
            "stck_sdpr": "20500",
            "antc_cnpr": "18200",
            "antc_cntg_vrss": "100",
            "antc_cntg_vrss_sign": "2",
            "antc_vol": "5000",
        }
        cands_sdpr = await screener.scan_universe(
            datetime(2026, 3, 6, 8, 59, 0), extra_symbols={"004090"}
        )
        assert cands_sdpr[0].prev_close == 20_500.0

        # Staleness fail-closed: stale daily parquet zeroes prev_4d_ret
        fp = MagicMock()
        fp.get_day_stock_features.return_value = {
            "004090": MagicMock(prior_atr20_pct=0.05, prior_adto20=8e9)
        }
        km = KisMarketDataAdapter(feature_provider=fp, nxt_file=None)
        km._features_loaded = True
        km._parquet_max_date = date(2026, 2, 1)
        km._prev_4d_rets = {"004090": -18.0}
        feats = await km.get_symbol_features(date(2026, 3, 6))
        assert feats["004090"].prev_4d_ret == 0.0

    asyncio.run(_run())


def test_order_executor_open_auction_cancel_window() -> None:
    async def _run() -> None:
        strat = build_v4_strategies(_make_args("open_panic_mr"), "pessimistic")[0]
        broker = BacktestBrokerAdapter(initial_capital=10_000_000.0)
        clock = MagicMock()
        clock.now.return_value = datetime(2026, 3, 5, 8, 59, 0)
        executor = OrderExecutor(
            strategy=strat,
            broker=broker,
            clock=clock,
            risk_guard=DailyRiskGuard.for_strategy(strat),
            audit_sink=MagicMock(),
        )
        req = OrderRequest(
            symbol="004090", side=OrderSide.BUY, order_type=OrderType.LIMIT,
            quantity=10, price=18_000.0, tag="OPEN_PANIC_MR_OPEN_AUCTION",
            created_at=datetime(2026, 3, 5, 8, 59, 0), exchange="KRX", is_auction=True,
        )
        ret = await broker.submit_order(req)
        executor._auction_order_ids.add(ret.order_id)

        await executor.cancel_stale_buy_orders(datetime(2026, 3, 5, 8, 59, 45))
        assert len(broker.get_pending_orders()) == 1

        await executor.cancel_stale_buy_orders(datetime(2026, 3, 5, 9, 1, 0))
        assert len(broker.get_pending_orders()) == 0

    asyncio.run(_run())
