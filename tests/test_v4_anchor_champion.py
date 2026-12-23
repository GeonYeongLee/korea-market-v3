"""Unit tests for BacktestBrokerAdapter PENDING_OPEN_AUCTION and Anchor Overnight Champion."""

from __future__ import annotations

import asyncio
from datetime import date, datetime, time

import pyarrow as pa
import pyarrow.parquet as pq

from core.krx_ticks import round_to_krx_tick
from v4.adapters.backtest.broker import BacktestBrokerAdapter
from v4.adapters.backtest.parquet_loader import load_day_bar_index
from v4.models import (
    MinuteBar,
    OrderRequest,
    OrderSide,
    OrderStatus,
    OrderType,
    Position,
    ScreenerCandidate,
    TickEvent,
)
from v4.strategy.anchor_entry import AnchorCloseEntryV4
from v4.strategy.anchor_exit import AnchorOvernightExitV4
from v4.strategy.anchor_scanner import AnchorOvernightScannerV4


def _seed_overnight_position(broker: BacktestBrokerAdapter, symbol: str = "005930") -> None:
    broker.positions[symbol] = Position(
        symbol=symbol,
        quantity=10,
        avg_price=50_000.0,
        current_price=50_000.0,
        entry_dt=datetime(2026, 3, 2, 15, 30),
        strategy_id="anchor_overnight",
        venue="KRX",
        metadata={"is_nxt_eligible": True},
    )


def _open_auction_sell_req(symbol: str = "005930", price: float = 50_000.0) -> OrderRequest:
    return OrderRequest(
        symbol=symbol,
        side=OrderSide.SELL,
        order_type=OrderType.MARKET,
        quantity=10,
        price=price,
        tag="KRX_OPEN_AUCTION_RESERVE_EXIT",
        created_at=datetime(2026, 3, 3, 8, 55),
        exchange="KRX",
        is_auction=True,
        strategy_id="anchor_overnight",
    )


def test_open_auction_sell_queues_and_fills_on_first_regular_tick_without_premarket() -> None:
    broker = BacktestBrokerAdapter(
        initial_capital=10_000_000.0,
        auction_slippage_rate=0.0,
        touch_limit_fills=True,
    )
    _seed_overnight_position(broker)
    broker.current_dt = datetime(2026, 3, 3, 8, 55)

    ev = asyncio.run(broker.submit_order(_open_auction_sell_req()))
    assert ev.status == OrderStatus.PENDING
    assert ev.message == "PENDING_OPEN_AUCTION"
    assert len(broker.completed_trades) == 0

    broker.on_tick(
        TickEvent(
            symbol="005930",
            dt=datetime(2026, 3, 3, 9, 0, 1),
            price=51_200.0,
            volume=100,
            day_open=51_000.0,
            krx_day_open=51_000.0,
        )
    )
    assert len(broker.pending_orders) == 0
    assert len(broker.completed_trades) == 1
    assert broker.completed_trades[0].exit_price == 51_000.0
    assert broker.completed_trades[0].exit_reason == "KRX_OPEN_AUCTION_RESERVE_EXIT"


def test_open_auction_sell_ignores_premarket_tick_and_fills_at_krx_open() -> None:
    broker = BacktestBrokerAdapter(
        initial_capital=10_000_000.0,
        auction_slippage_rate=0.0,
        touch_limit_fills=True,
    )
    _seed_overnight_position(broker)

    broker.on_tick(
        TickEvent(
            symbol="005930",
            dt=datetime(2026, 3, 3, 8, 49, 0),
            price=48_000.0,
            volume=50,
            day_open=0.0,
            krx_day_open=0.0,
        )
    )
    ev = asyncio.run(broker.submit_order(_open_auction_sell_req(price=48_000.0)))
    assert ev.status == OrderStatus.PENDING
    assert ev.message == "PENDING_OPEN_AUCTION"
    assert len(broker.completed_trades) == 0

    broker.on_tick(
        TickEvent(
            symbol="005930",
            dt=datetime(2026, 3, 3, 9, 0, 0),
            price=50_600.0,
            volume=200,
            day_open=50_500.0,
            krx_day_open=50_500.0,
        )
    )
    assert len(broker.completed_trades) == 1
    assert broker.completed_trades[0].exit_price == 50_500.0
    assert len(broker.pending_orders) == 0


def test_open_auction_sell_bar_only_ignores_premarket_bar_and_fills_on_regular_bar() -> None:
    broker = BacktestBrokerAdapter(
        initial_capital=10_000_000.0,
        auction_slippage_rate=0.0,
        touch_limit_fills=False,
    )
    _seed_overnight_position(broker)
    broker.current_dt = datetime(2026, 3, 3, 8, 55)

    ev = asyncio.run(broker.submit_order(_open_auction_sell_req()))
    assert ev.status == OrderStatus.PENDING
    assert ev.message == "PENDING_OPEN_AUCTION"

    broker.on_bar(
        MinuteBar(
            symbol="005930",
            dt=datetime(2026, 3, 3, 8, 56),
            open=49_000.0,
            high=49_100.0,
            low=48_900.0,
            close=49_000.0,
            volume=100,
            is_premarket=True,
        )
    )
    assert len(broker.completed_trades) == 0

    broker.on_bar(
        MinuteBar(
            symbol="005930",
            dt=datetime(2026, 3, 3, 9, 0),
            open=52_000.0,
            high=52_300.0,
            low=51_800.0,
            close=52_100.0,
            volume=500,
            is_premarket=False,
        )
    )
    assert len(broker.completed_trades) == 1
    assert broker.completed_trades[0].exit_price == 52_000.0
    assert len(broker.pending_orders) == 0


def _make_cand(
    symbol: str,
    rank: int,
    change_pct: float,
    *,
    body_ret: float = 7.0,
    upper_shadow: float = 0.03,
    ratio_60d: float = 1.02,
    turnover: float = 100_000_000_000.0,
) -> ScreenerCandidate:
    return ScreenerCandidate(
        symbol=symbol,
        as_of=datetime(2026, 3, 2, 15, 20),
        turnover=turnover,
        turnover_rank=rank,
        day_open=10_000.0,
        day_high=10_800.0,
        day_low=9_900.0,
        current_price=10_700.0,
        prev_close=10_000.0,
        change_pct=change_pct,
        body_ret=body_ret,
        upper_shadow=upper_shadow,
        ratio_60d=ratio_60d,
    )


def test_scanner_champion_thresholds_and_regime_exclusions() -> None:
    scanner = AnchorOvernightScannerV4()
    scanner.on_day_open(date(2026, 3, 2))

    # Median = +0.5% (mild up): top10 requires >= 8%, top20 requires >= 10%, max <= 22%.
    cands_bull = [
        _make_cand("A00001", 1, 7.9),   # rejected (< 8%)
        _make_cand("A00002", 2, 8.2),   # accepted (top10 >= 8%)
        _make_cand("A00003", 11, 9.9),  # rejected (top20 < 10%)
        _make_cand("A00004", 12, 10.5), # accepted (top20 >= 10%)
        _make_cand("A00005", 3, 22.5),  # rejected (> 22%)
        _make_cand("A00006", 6, 0.5),
        _make_cand("A00007", 7, 0.2),
        _make_cand("A00008", 8, 0.0),
    ]
    sel = scanner.select_from_screener(cands_bull)
    assert [c.symbol for c in sel] == ["A00002", "A00004"]
    assert all(c.metadata["regime"] == "BREAKOUT" for c in sel)

    # MILD_LEADER disabled by default (0 <= med < 1.0 and no breakout).
    cands_mild = [
        _make_cand("M00001", 1, 3.0, body_ret=2.0),
        _make_cand("M00002", 2, 0.5, body_ret=0.5),
        _make_cand("M00003", 3, 0.4, body_ret=0.4),
        _make_cand("M00004", 4, 0.2, body_ret=0.2),
        _make_cand("M00005", 5, 0.1, body_ret=0.1),
    ]
    assert scanner.select_from_screener(cands_mild) == []

    # BLEED_BO disabled by default (-1.5 < med < 0.0).
    cands_bleed = [
        _make_cand("B00001", 1, 12.0),
        _make_cand("B00002", 2, -0.5, body_ret=0.0),
        _make_cand("B00003", 3, -0.6, body_ret=0.0),
        _make_cand("B00004", 4, -0.7, body_ret=0.0),
        _make_cand("B00005", 5, -0.8, body_ret=0.0),
    ]
    assert scanner.select_from_screener(cands_bleed) == []


def test_entry_split_dyn_notional() -> None:
    entry = AnchorCloseEntryV4()
    assert entry.resolve_slot_notional(1, 10_000_000.0, 5_000_000.0) == 10_000_000.0
    assert entry.resolve_slot_notional(2, 10_000_000.0, 5_000_000.0) == 5_000_000.0
    assert entry.resolve_slot_notional(3, 9_000_000.0, 3_000_000.0) == 3_000_000.0


def test_exit_nxt_premarket_profit_limit_loss_hold_and_non_nxt_blocked() -> None:
    exit_pol = AnchorOvernightExitV4(
        hold_minutes=0,
        premarket_exit_time=time(8, 30),
        premarket_profit_only=True,
        premarket_collar_pct=0.002,
    )
    exit_pol.on_day_open(date(2026, 3, 3))

    nxt_profit = Position(
        symbol="005930",
        quantity=10,
        avg_price=50_000.0,
        current_price=51_000.0,
        entry_dt=datetime(2026, 3, 2, 15, 30),
        strategy_id="anchor_overnight",
        metadata={"is_nxt_eligible": True},
    )
    pm_bar_profit = MinuteBar(
        symbol="005930",
        dt=datetime(2026, 3, 3, 8, 30),
        open=51_000.0,
        high=51_100.0,
        low=50_900.0,
        close=51_000.0,
        volume=10,
        is_premarket=True,
    )
    sig = exit_pol.evaluate_exit(nxt_profit, bar=pm_bar_profit)
    assert sig is not None
    assert sig.reason == "NXT_PREMARKET_PROFIT_EXIT"
    assert sig.exchange == "NXT"
    assert sig.order_type == OrderType.LIMIT
    expected_lim = float(
        round_to_krx_tick(51_000.0 * (1.0 - 0.002), side="SELL", round_mode="floor")
    )
    assert sig.target_price == expected_lim

    # Loss NXT position at 08:30 is held until 08:55 KRX opening-call reserve.
    nxt_loss = Position(
        symbol="000660",
        quantity=10,
        avg_price=200_000.0,
        current_price=198_000.0,
        entry_dt=datetime(2026, 3, 2, 15, 30),
        strategy_id="anchor_overnight",
        metadata={"is_nxt_eligible": True},
    )
    pm_bar_loss = MinuteBar(
        symbol="000660",
        dt=datetime(2026, 3, 3, 8, 30),
        open=198_000.0,
        high=198_500.0,
        low=197_500.0,
        close=198_000.0,
        volume=10,
        is_premarket=True,
    )
    assert exit_pol.evaluate_exit(nxt_loss, bar=pm_bar_loss) is None

    reserve_actions = exit_pol.planned_live_exit_actions(
        {"000660": nxt_loss}, datetime(2026, 3, 3, 8, 55)
    )
    assert len(reserve_actions) == 1
    res_sig, cancel_sells = reserve_actions[0]
    assert res_sig.reason == "KRX_OPEN_AUCTION_RESERVE_EXIT"
    assert res_sig.is_auction is True
    assert cancel_sells is True

    # Non-NXT position in profit at 08:30 is never submitted to NXT.
    krx_only = Position(
        symbol="010130",
        quantity=1,
        avg_price=800_000.0,
        current_price=820_000.0,
        entry_dt=datetime(2026, 3, 2, 15, 30),
        strategy_id="anchor_overnight",
        metadata={"is_nxt_eligible": False},
    )
    pm_bar_krx = MinuteBar(
        symbol="010130",
        dt=datetime(2026, 3, 3, 8, 30),
        open=820_000.0,
        high=820_000.0,
        low=820_000.0,
        close=820_000.0,
        volume=5,
        is_premarket=True,
    )
    assert exit_pol.evaluate_exit(krx_only, bar=pm_bar_krx) is None


def test_parquet_loader_premarket_merge_isolates_regular_cum_turnover(tmp_path) -> None:
    d = date(2026, 3, 3)
    base = tmp_path / "dataset"
    daily_dir = base / "daily" / "20260303"
    packed_dir = base / "daily_packed"
    ext_dir = base / "daily_packed_extended"
    daily_dir.mkdir(parents=True)
    packed_dir.mkdir(parents=True)
    ext_dir.mkdir(parents=True)

    reg_tbl = pa.table(
        {
            "symbol": ["005930", "005930"],
            "timestamp": [datetime(2026, 3, 3, 9, 0), datetime(2026, 3, 3, 9, 1)],
            "open": [50_000.0, 50_100.0],
            "high": [50_200.0, 50_300.0],
            "low": [49_900.0, 50_000.0],
            "close": [50_100.0, 50_200.0],
            "volume": [100, 200],
            "turnover": [5_000_000.0, 10_000_000.0],
            "vwap": [50_050.0, 50_150.0],
            "is_premarket": [False, False],
        }
    )
    ext_tbl = pa.table(
        {
            "symbol": ["005930", "005930"],
            "timestamp": [datetime(2026, 3, 3, 8, 30), datetime(2026, 3, 3, 15, 45)],
            "open": [49_500.0, 51_000.0],
            "high": [49_600.0, 51_000.0],
            "low": [49_400.0, 51_000.0],
            "close": [49_500.0, 51_000.0],
            "volume": [50, 30],
            "turnover": [2_475_000.0, 1_530_000.0],
            "vwap": [49_500.0, 51_000.0],
            "is_premarket": [False, False],
        }
    )
    pq.write_table(reg_tbl, packed_dir / "20260303.parquet")
    pq.write_table(ext_tbl, ext_dir / "20260303.parquet")

    idx_no_pm = load_day_bar_index(str(daily_dir), d, include_premarket=False)
    idx_with_pm = load_day_bar_index(str(daily_dir), d, include_premarket=True)

    assert len(idx_no_pm.dts) == 2
    assert len(idx_with_pm.dts) == 3  # 08:30 included, 15:45 excluded
    assert idx_with_pm.is_pms == [True, False, False]
    assert idx_with_pm.cum_tos[0] == 0.0
    reg_no_pm = dict(zip(idx_no_pm.dts, idx_no_pm.cum_tos, strict=True))
    reg_with_pm = {
        dt: ct
        for dt, ct, pm in zip(idx_with_pm.dts, idx_with_pm.cum_tos, idx_with_pm.is_pms, strict=True)
        if not pm
    }
    assert reg_with_pm == reg_no_pm


def test_exit_nxt_premarket_retry_cap_defers_cleanly_to_krx_0855() -> None:
    exit_pol = AnchorOvernightExitV4(
        hold_minutes=0,
        premarket_exit_time=time(8, 30),
        premarket_profit_only=True,
        premarket_collar_pct=0.002,
    )
    exit_pol.on_day_open(date(2026, 3, 3))
    pos = Position(
        symbol="005930",
        quantity=10,
        avg_price=50_000.0,
        current_price=51_000.0,
        entry_dt=datetime(2026, 3, 2, 15, 30),
        strategy_id="anchor_overnight",
        metadata={"is_nxt_eligible": True},
    )

    for sec in (0, 10, 20):
        dt = datetime(2026, 3, 3, 8, 30, sec)
        tick = TickEvent(symbol="005930", dt=dt, price=51_000.0, volume=10)
        sig = exit_pol.evaluate_exit(pos, tick=tick)
        assert sig is not None
        assert sig.reason == "NXT_PREMARKET_PROFIT_EXIT"
        exit_pol.rollback_live_exit("005930", is_krx_open=False, at=dt)

    # 4th tick after 3 rejections must NOT emit another NXT premarket order.
    tick_4 = TickEvent(symbol="005930", dt=datetime(2026, 3, 3, 8, 31, 0), price=51_200.0, volume=10)
    assert exit_pol.evaluate_exit(pos, tick=tick_4) is None

    # 08:55 KRX opening-call reserve must still fire immediately with zero backoff.
    reserve = exit_pol.planned_live_exit_actions({"005930": pos}, datetime(2026, 3, 3, 8, 55))
    assert len(reserve) == 1
    res_sig, cancel_sells = reserve[0]
    assert res_sig.reason == "KRX_OPEN_AUCTION_RESERVE_EXIT"
    assert res_sig.is_auction is True
    assert cancel_sells is True


def test_screener_entry_preserves_is_nxt_eligible_on_position_metadata() -> None:
    from v4.models import EntrySignal
    from v4.order_executor import OrderExecutor
    from v4.risk import DailyRiskGuard
    from v4.strategy.composite import CompositeStrategyV4

    class _ManualClock:
        def now(self) -> datetime:
            return datetime(2026, 3, 2, 15, 25)

        def sync_time(self, dt: datetime) -> None:
            return None

    strat = CompositeStrategyV4(
        scanner=AnchorOvernightScannerV4(),
        entry=AnchorCloseEntryV4(),
        exit_policy=AnchorOvernightExitV4(),
        total_capital=10_000_000.0,
        max_daily_positions=2,
        base_slots=2,
        allow_overnight=True,
        enable_premarket=True,
        strategy_id="anchor_overnight",
    )
    strat.on_day_open(date(2026, 3, 2), cash=10_000_000.0)
    broker = BacktestBrokerAdapter(initial_capital=10_000_000.0, auction_slippage_rate=0.0)
    broker.current_dt = datetime(2026, 3, 2, 15, 25)
    executor = OrderExecutor(
        strategy=strat,
        broker=broker,
        clock=_ManualClock(),
        risk_guard=DailyRiskGuard.for_strategy(strat),
    )

    sig = EntrySignal(
        symbol="005930",
        dt=datetime(2026, 3, 2, 15, 25),
        trigger_price=50_000.0,
        collar_cap_price=50_500.0,
        target_notional=5_000_000.0,
        reason="AUCTION_CLOSE_BETTING",
        order_type=OrderType.LIMIT,
        exchange="KRX",
        is_auction=True,
        strategy_id="anchor_overnight",
        metadata={
            "is_nxt_eligible": True,
            "ref_bar": {"open": 48_000.0, "high": 50_200.0, "low": 47_900.0, "close": 50_000.0},
        },
    )
    asyncio.run(executor.submit_entry_order("005930", None, sig))
    broker.on_bar(
        MinuteBar(
            symbol="005930",
            dt=datetime(2026, 3, 2, 15, 30),
            open=50_100.0,
            high=50_100.0,
            low=50_100.0,
            close=50_100.0,
            volume=1000,
        )
    )
    asyncio.run(executor.drain_order_events())
    pos = broker.get_position("005930")
    assert pos is not None
    assert pos.metadata.get("is_nxt_eligible") is True
