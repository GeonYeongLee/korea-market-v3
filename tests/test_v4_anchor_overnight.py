"""
Comprehensive Unit, Parity, Futures-Readiness, and 2-Day Live E2E Tests
for Korea Market v4 Anchor Overnight (`15:20 -> 15:30 / 08:00 NXT / 09:00 KRX`).
"""

from __future__ import annotations

import argparse
import asyncio
from datetime import date, datetime, time
from pathlib import Path

import pyarrow as pa
import pytest

from core.krx_ticks import round_to_krx_tick
from v4.adapters._symbol_filter import is_valid_krx_common_stock
from v4.adapters.backtest._krx_daily import dedup_sorted_day_table
from v4.adapters.backtest.broker import BacktestBrokerAdapter
from v4.adapters.backtest.feed import BacktestRealtimeFeed
from v4.adapters.kis.broker import KisLiveBrokerAdapter
from v4.adapters.kis.clock import KisLiveClock
from v4.adapters.kis.market_data import KisMarketDataAdapter
from v4.adapters.kis.screener import KisScreenerAdapter
from v4.adapters.kis.venue import KisVenueResolver
from v4.interfaces import IRealtimeFeedPort, IScreenerPort
from v4.market_rules import (
    AssetClass,
    KrxEquityMarketRules,
    cme_mnq_rules,
    cme_nq_rules,
)
from v4.models import (
    BarCloseEvent,
    ConditionCandidate,
    IntradaySnapshot,
    MarketEvent,
    MinuteBar,
    MinutePulseEvent,
    OrderEvent,
    OrderRequest,
    OrderSide,
    OrderStatus,
    OrderType,
    Position,
    ScreenerCandidate,
    SessionSchedule,
    SymbolFeatures,
    TickEvent,
)
from v4.portfolio_coordinator import PortfolioCoordinator, ScopedBrokerAdapter
from v4.position_store import JsonPositionStore
from v4.risk import DailyRiskGuard
from v4.runner import UnifiedTradingRunner
from v4.strategy.anchor_exit import AnchorOvernightExitV4
from v4.strategy.factory import build_v4_strategies


def _run(coro):
    return asyncio.run(coro)


def test_market_rules_krx_and_cme_nq_futures() -> None:
    krx = KrxEquityMarketRules()
    assert krx.asset_class == AssetClass.KR_EQUITY and krx.currency == "KRW"
    for px in (1_537.0, 3_423.0, 12_345.0, 34_567.0, 123_456.0, 345_678.0, 789_123.0):
        assert krx.round_price(px, "BUY", "floor") == float(round_to_krx_tick(px, "BUY", "floor"))
        assert krx.round_price(px, "SELL", "ceil") == float(round_to_krx_tick(px, "SELL", "ceil"))
    wins = {w.name: w for w in krx.default_sessions(time(9, 0), time(15, 30))}
    assert wins["NXT_PREMARKET"].contains(time(8, 15))
    assert not wins["NXT_PREMARKET"].contains(time(8, 55))
    assert wins["KRX_CLOSE_AUCTION"].contains(time(15, 25))

    nq = cme_nq_rules()
    mnq = cme_mnq_rules()
    assert nq.asset_class == AssetClass.US_FUTURE and nq.currency == "USD"
    assert nq.tick_size(20500.0) == 0.25 and nq.contract_multiplier == 20.0
    assert mnq.contract_multiplier == 2.0
    assert nq.round_price(20500.37, "BUY", "floor") == 20500.25
    assert nq.round_price(20500.37, "SELL", "ceil") == 20500.50
    assert nq.notional_value(20000.0, 1) == 400_000.0
    globex = nq.default_sessions()[0]
    assert globex.crosses_midnight
    assert globex.contains(time(23, 30)) and globex.contains(time(2, 15))
    assert not globex.contains(time(17, 30))


def test_symbol_filter_preserves_woo_common_and_rejects_pref_etf() -> None:
    # Common stocks including '우'/'리츠'/'PLUS' inside company names
    assert is_valid_krx_common_stock("047040", "대우건설")
    assert is_valid_krx_common_stock("316140", "우리금융지주")
    assert is_valid_krx_common_stock("105840", "우진")
    assert is_valid_krx_common_stock("458650", "성우")
    assert is_valid_krx_common_stock("138040", "메리츠금융지주")
    assert is_valid_krx_common_stock("037270", "YG PLUS")
    assert is_valid_krx_common_stock("369370", "블리츠웨이엔터테인먼트")
    # Preferred / ETF / REIT / SPAC rejections
    assert not is_valid_krx_common_stock("005935", "삼성전자우")
    assert not is_valid_krx_common_stock("000010", "삼성전자우B")
    assert not is_valid_krx_common_stock("069500", "KODEX 200")
    assert not is_valid_krx_common_stock("145270", "케이탑리츠")
    assert not is_valid_krx_common_stock("450000", "미래에셋비전스팩1호")


def test_position_store_persistence_and_reconciliation(tmp_path: Path) -> None:
    store = JsonPositionStore(tmp_path / "positions_ledger.json")
    t1_dt = datetime(2026, 11, 25, 15, 30, 0)
    pos = Position(
        symbol="005930",
        quantity=100,
        avg_price=50_000.0,
        current_price=50_000.0,
        entry_dt=t1_dt,
        strategy_id="anchor_overnight",
        metadata={"is_nxt_eligible": True},
    )
    store.upsert(pos)

    # Simulate next-morning KIS balance sync resetting entry_dt=now() and clearing strategy_id
    t2_now = datetime(2026, 11, 26, 7, 55, 0)
    broker_positions = {
        "005930": Position(
            symbol="005930",
            quantity=100,
            avg_price=50_000.0,
            current_price=50_500.0,
            entry_dt=t2_now,
        ),
        "035420": Position(
            symbol="035420",
            quantity=5,
            avg_price=200_000.0,
            current_price=201_000.0,
            entry_dt=t2_now,
        ),
    }
    reconciled = store.reconcile_with_broker_positions(broker_positions)
    assert reconciled["005930"].entry_dt == t1_dt
    assert reconciled["005930"].strategy_id == "anchor_overnight"
    assert reconciled["005930"].metadata["is_nxt_eligible"] is True
    assert reconciled["035420"].strategy_id == "external"


def test_dedup_sorted_day_table_drops_duplicate_1530_row() -> None:
    dts = [
        datetime(2026, 12, 1, 15, 30, 0),
        datetime(2026, 12, 1, 15, 30, 0),
        datetime(2026, 12, 1, 15, 30, 0),
    ]
    syms = ["000660", "000660", "005930"]
    tbl = pa.table(
        {
            "symbol": syms,
            "close": [1260000.0, 1286000.0, 193200.0],
            "turnover": [3.46e11, 0.0, 2.88e11],
        }
    )
    out_tbl, deduped = dedup_sorted_day_table(tbl, dts, syms)
    assert deduped is True
    assert out_tbl.num_rows == 2
    assert out_tbl["close"].to_pylist() == [1260000.0, 193200.0]


def test_backtest_broker_1530_auction_fill_collar_and_zero_slippage() -> None:
    broker = BacktestBrokerAdapter(
        initial_capital=10_000_000.0, slippage_rate=0.00035, auction_slippage_rate=0.0
    )
    t_submit = datetime(2026, 11, 25, 15, 20, 0)
    req_ok = OrderRequest(
        symbol="005930",
        side=OrderSide.BUY,
        order_type=OrderType.LIMIT,
        quantity=100,
        price=50_200.0,
        tag="AUCTION_CLOSE_BETTING",
        created_at=t_submit,
        exchange="KRX",
        is_auction=True,
        strategy_id="anchor_overnight",
    )
    req_cap_fail = OrderRequest(
        symbol="000660",
        side=OrderSide.BUY,
        order_type=OrderType.LIMIT,
        quantity=10,
        price=100_500.0,
        tag="AUCTION_CLOSE_BETTING",
        created_at=t_submit,
        exchange="KRX",
        is_auction=True,
        strategy_id="anchor_overnight",
    )
    ev1 = _run(broker.submit_order(req_ok))
    ev2 = _run(broker.submit_order(req_cap_fail))
    assert ev1.status == OrderStatus.PENDING and ev2.status == OrderStatus.PENDING
    assert len(broker.get_pending_orders()) == 2
    assert broker._reserved_cash > 0.0

    events_seen: list[OrderEvent] = []
    broker.on_execution_event(events_seen.append)
    # 15:30:00 bars arrive
    broker.on_bar(
        MinuteBar(
            "005930",
            datetime(2026, 11, 25, 15, 30, 0),
            50_000.0,
            50_100.0,
            50_000.0,
            50_100.0,
            1000,
        )
    )
    broker.on_bar(
        MinuteBar(
            "000660",
            datetime(2026, 11, 25, 15, 30, 0),
            100_000.0,
            102_000.0,
            100_000.0,
            102_000.0,
            1000,
        )
    )
    assert broker._reserved_cash == 0.0
    pos_ok = broker.get_position("005930")
    assert (
        pos_ok is not None
        and pos_ok.avg_price == 50_100.0
        and pos_ok.strategy_id == "anchor_overnight"
    )
    assert broker.get_position("000660") is None
    assert any(
        e.symbol == "000660"
        and e.status == OrderStatus.CANCELLED
        and e.message == "COLLAR_CAP_EXCEEDED"
        for e in events_seen
    )

    # Next-day 08:10 NXT LIMIT sell: exact 0% slippage
    sell_ev = _run(
        broker.submit_order(
            OrderRequest(
                symbol="005930",
                side=OrderSide.SELL,
                order_type=OrderType.LIMIT,
                quantity=100,
                price=51_700.0,
                tag="NXT_0800_EARLY_TAKE_PROFIT",
                created_at=datetime(2026, 11, 26, 8, 10, 0),
                exchange="NXT",
                is_auction=False,
                strategy_id="anchor_overnight",
            )
        )
    )
    assert sell_ev.status == OrderStatus.FILLED and sell_ev.filled_price == 51_700.0
    assert sell_ev.strategy_id == "anchor_overnight"


def test_kis_screener_and_nxt_limit_guard() -> None:
    class _FakeRestClient:
        def get_volume_rank(
            self, market="0000", rank_sort="3", market_div="UN", exclude_target="0000001000"
        ):
            return [
                {
                    "mksc_shrn_iscd": "069500",
                    "hts_kor_isnm": "KODEX 200",
                    "_tot_to": 900e9,
                    "stck_prpr": "30000",
                },
                {
                    "mksc_shrn_iscd": "047040",
                    "hts_kor_isnm": "대우건설",
                    "_tot_to": 250e9,
                    "stck_prpr": "5500",
                },
                {
                    "mksc_shrn_iscd": "005935",
                    "hts_kor_isnm": "삼성전자우",
                    "_tot_to": 200e9,
                    "stck_prpr": "45000",
                },
            ]

        def get_current_price(self, symbol, market_div="J"):
            assert market_div == "J"
            return {
                "stck_oprc": "5000",
                "stck_hgpr": "5550",
                "stck_lwpr": "4980",
                "stck_prpr": "5500",
                "stck_sdpr": "4900",
            }

        def get_daily_bars(self, symbol, days=90, market_div="J"):
            return [{"stck_bsop_date": "20261124", "stck_hgpr": "5400"}]

    class _FakeKisMdata(KisMarketDataAdapter):
        def __init__(self):
            self.venue = KisVenueResolver({"047040"})

        async def get_symbol_features(self, d):
            return {}

    screener = KisScreenerAdapter(_FakeRestClient(), _FakeKisMdata())
    cands = _run(screener.scan_universe(datetime(2026, 11, 25, 15, 20, 0), max_candidates=10))
    assert [c.symbol for c in cands] == ["047040"]
    assert cands[0].turnover_rank == 1
    assert abs(cands[0].ratio_60d - (5500.0 / 5400.0)) < 1e-6

    # NXT MARKET rejection guard in KisLiveBrokerAdapter
    class _FakeClock(KisLiveClock):
        def __init__(self):
            self._dt = datetime(2026, 11, 26, 8, 5, 0)

        def now(self):
            return self._dt

    class _DummyClient:
        pass

    kis_broker = KisLiveBrokerAdapter(
        client=_DummyClient(), clock=_FakeClock(), venue=KisVenueResolver({"047040"})
    )
    rej = _run(
        kis_broker.submit_order(
            OrderRequest(
                symbol="047040",
                side=OrderSide.SELL,
                order_type=OrderType.MARKET,
                quantity=10,
                exchange="NXT",
                tag="NXT_0800_EARLY_TAKE_PROFIT",
                strategy_id="anchor_overnight",
            )
        )
    )
    assert rej.status == OrderStatus.REJECTED and "NXT_REQUIRES_LIMIT_ORDER" in rej.message


def test_two_day_combined_live_clock_e2e_simulation(tmp_path: Path) -> None:
    """
    Full 2-day E2E live-clock simulation:
    Day 1 15:20: 2 closing-auction BUYs (005930 NXT, 000660 non-NXT) -> 15:30 fills -> ledger saved.
    Day 2 restart at 07:55: ledger restores Day 1 entry_dt -> 08:00 NXT LIMIT TP submitted & filled for 005930;
    08:50 KRX MARKET open auction submitted & filled for 000660 -> 09:01 all_weather breakout -> 15:15 timeout.
    """
    ledger_path = tmp_path / "positions_ledger.json"
    d1, d2 = date(2026, 11, 25), date(2026, 11, 26)

    class _SimFeed(IRealtimeFeedPort):
        def __init__(self, events: list[MarketEvent]) -> None:
            self._events = list(events)
            self._subs: list[str] = []

        async def start(self) -> None:
            pass

        async def stop(self) -> None:
            pass

        async def subscribe(self, symbol: str, is_nxt: bool | None = None) -> bool:
            if symbol not in self._subs:
                self._subs.append(symbol)
            return True

        async def unsubscribe(self, symbol: str) -> None:
            if symbol in self._subs:
                self._subs.remove(symbol)

        def active_symbols(self) -> list[str]:
            return list(self._subs)

        async def stream_events(self, start_date=None, end_date=None):
            for ev in self._events:
                yield ev

    class _SimClock:
        def __init__(self, start_dt: datetime) -> None:
            self._dt = start_dt

        def now(self) -> datetime:
            return self._dt

        def today(self) -> date:
            return self._dt.date()

        def time(self) -> time:
            return self._dt.time()

        def sync_time(self, dt: datetime) -> None:
            self._dt = dt

        async def sleep(self, seconds: float) -> None:
            pass

    class _SimMarketData:
        async def get_session_schedule(self, d: date) -> SessionSchedule:
            return SessionSchedule(d, time(9, 0), time(15, 30))

        async def get_symbol_features(self, d: date) -> dict[str, SymbolFeatures]:
            return {
                "005930": SymbolFeatures(
                    "005930", 0.05, 50_000_000_000.0, 45_000.0, True, 49_500.0
                ),
                "000660": SymbolFeatures(
                    "000660", 0.05, 50_000_000_000.0, 90_000.0, False, 99_000.0
                ),
                "035420": SymbolFeatures(
                    "035420", 0.09, 10_000_000_000.0, 196_000.0, True, 200_000.0
                ),
            }

        async def get_prev_closes(self, d: date) -> dict[str, float]:
            return {"005930": 45_000.0, "000660": 90_000.0, "035420": 196_000.0}

    class _SimScreener(IScreenerPort):
        async def scan_universe(
            self, as_of: datetime, max_candidates: int = 30
        ) -> list[ScreenerCandidate]:
            if as_of.date() != d1:
                return []
            return [
                ScreenerCandidate(
                    "005930",
                    as_of=as_of,
                    turnover=300e9,
                    turnover_rank=1,
                    day_open=46_500.0,
                    day_high=50_200.0,
                    day_low=46_400.0,
                    current_price=50_000.0,
                    prev_close=45_000.0,
                    change_pct=11.11,
                    body_ret=7.53,
                    upper_shadow=0.05,
                    ratio_60d=1.01,
                    is_nxt_eligible=True,
                ),
                ScreenerCandidate(
                    "000660",
                    as_of=as_of,
                    turnover=250e9,
                    turnover_rank=2,
                    day_open=93_000.0,
                    day_high=100_200.0,
                    day_low=92_800.0,
                    current_price=100_000.0,
                    prev_close=90_000.0,
                    change_pct=11.11,
                    body_ret=7.53,
                    upper_shadow=0.05,
                    ratio_60d=1.01,
                    is_nxt_eligible=False,
                ),
            ]

    class _SimCond:
        async def poll_candidates(
            self, as_of: datetime, seq: str = "0"
        ) -> list[ConditionCandidate]:
            if as_of == datetime(2026, 11, 26, 9, 2, 0):
                return [
                    ConditionCandidate(
                        symbol="035420",
                        day_open=200_000.0,
                        krx_day_low=199_500.0,
                        prior_krx_day_low=199_500.0,
                        krx_cum_turnover=3_000_000_000.0,
                        current_price=207_500.0,
                        prev_close=196_000.0,
                        bar_open=200_000.0,
                        bar_high=207_500.0,
                        bar_low=199_500.0,
                        bar_close=207_500.0,
                        bar_volume=1000,
                        bar_turnover=3_000_000_000.0,
                        bar_dt=as_of,
                        curr_bar_surge_ok=True,
                        prev_bar_surge_ok=True,
                        is_nxt_eligible=True,
                        seq=seq,
                        as_of=as_of,
                    )
                ]
            return []

        async def get_intraday_snapshot(
            self, symbol: str, as_of: datetime
        ) -> IntradaySnapshot | None:
            return None

        async def get_recent_minute_bars(
            self, symbol: str, as_of: datetime, limit: int = 30
        ) -> list[MinuteBar]:
            return []

    args = argparse.Namespace(
        strategy="combined", capital=10_000_000.0, slots=2, dynamic=True, strict_v3_parity=False
    )
    strats_day1 = build_v4_strategies(args, "pessimistic")
    broker_day1 = BacktestBrokerAdapter(initial_capital=10_000_000.0, execution_mode="pessimistic")
    store_day1 = JsonPositionStore(ledger_path)
    events_day1 = [
        MinutePulseEvent(datetime(2026, 11, 25, 15, 20, 0)),
        BarCloseEvent(
            "005930",
            datetime(2026, 11, 25, 15, 30, 0),
            MinuteBar(
                "005930",
                datetime(2026, 11, 25, 15, 30, 0),
                50_000.0,
                50_000.0,
                50_000.0,
                50_000.0,
                5000,
            ),
        ),
        BarCloseEvent(
            "000660",
            datetime(2026, 11, 25, 15, 30, 0),
            MinuteBar(
                "000660",
                datetime(2026, 11, 25, 15, 30, 0),
                100_000.0,
                100_000.0,
                100_000.0,
                100_000.0,
                5000,
            ),
        ),
        MinutePulseEvent(datetime(2026, 11, 25, 15, 31, 0), is_session_end=True),
    ]
    feed1 = _SimFeed(events_day1)
    clock1 = _SimClock(datetime(2026, 11, 25, 15, 19, 0))
    mdata = _SimMarketData()
    runners1 = [
        UnifiedTradingRunner(
            s,
            clock1,
            mdata,
            _SimCond(),
            feed1,
            ScopedBrokerAdapter(
                broker_day1, s.strategy_id, drive_mtm=(i == 0), position_store=store_day1
            ),
            DailyRiskGuard(max_daily_loss=10_000_000.0, max_consecutive_losses=999)
            if s.allow_overnight
            else DailyRiskGuard(),
            is_live_tick_driven=True,
            screener=_SimScreener() if s.allow_overnight else None,
            position_store=store_day1 if s.allow_overnight else None,
        )
        for i, s in enumerate(strats_day1)
    ]
    _run(PortfolioCoordinator(feed1, broker_day1, runners1).run(d1, d1))
    assert set(broker_day1.positions.keys()) == {"005930", "000660"}
    assert broker_day1.positions["005930"].metadata.get("is_nxt_eligible") is True

    # Simulate fresh process restart on Day 2 07:55 (broker reloads positions with entry_dt=now)
    broker_day2 = BacktestBrokerAdapter(
        initial_capital=broker_day1.cash, execution_mode="pessimistic"
    )
    for sym, p in broker_day1.positions.items():
        broker_day2.positions[sym] = Position(
            symbol=sym,
            quantity=p.quantity,
            avg_price=p.avg_price,
            current_price=p.avg_price,
            entry_dt=datetime(2026, 11, 26, 7, 55, 0),
        )
    store_day2 = JsonPositionStore(ledger_path)
    store_day2.reconcile_with_broker_positions(broker_day2.positions)
    assert broker_day2.positions["005930"].entry_dt == datetime(2026, 11, 25, 15, 30, 0)
    assert broker_day2.positions["005930"].strategy_id == "anchor_overnight"

    strats_day2 = build_v4_strategies(args, "pessimistic")
    events_day2 = [
        MinutePulseEvent(datetime(2026, 11, 26, 8, 0, 0)),  # NXT resting LIMIT TP for 005930 fills
        MinutePulseEvent(
            datetime(2026, 11, 26, 8, 50, 0)
        ),  # KRX MARKET open auction for 000660 fills
        MinutePulseEvent(datetime(2026, 11, 26, 9, 1, 0)),  # all_weather refreshes freed cash
        MinutePulseEvent(datetime(2026, 11, 26, 9, 2, 0)),  # all_weather condition hits 035420
        TickEvent(
            "035420",
            datetime(2026, 11, 26, 9, 2, 5),
            price=207_500.0,
            volume=100,
            cum_turnover=3_000_000_000.0,
            day_open=200_000.0,
            krx_day_open=200_000.0,
            krx_day_low=199_500.0,
            tr_id="H0UNCNT0",
        ),
        MinutePulseEvent(
            datetime(2026, 11, 26, 15, 15, 0)
        ),  # all_weather hard_timeout=15:15 liquidation
    ]
    feed2 = _SimFeed(events_day2)
    clock2 = _SimClock(datetime(2026, 11, 26, 7, 55, 0))
    broker_day2.latest_prices.update({"005930": 53_500.0, "000660": 101_000.0, "035420": 209_000.0})
    runners2 = [
        UnifiedTradingRunner(
            s,
            clock2,
            mdata,
            _SimCond(),
            feed2,
            ScopedBrokerAdapter(
                broker_day2, s.strategy_id, drive_mtm=(i == 0), position_store=store_day2
            ),
            DailyRiskGuard(max_daily_loss=10_000_000.0, max_consecutive_losses=999)
            if s.allow_overnight
            else DailyRiskGuard(),
            is_live_tick_driven=True,
            screener=_SimScreener() if s.allow_overnight else None,
            position_store=store_day2 if s.allow_overnight else None,
        )
        for i, s in enumerate(strats_day2)
    ]
    trades2 = _run(PortfolioCoordinator(feed2, broker_day2, runners2).run(d2, d2))
    reasons = {t.symbol: (t.exit_reason, t.strategy_id) for t in trades2}
    assert reasons["005930"] == ("NXT_0800_EARLY_TAKE_PROFIT", "anchor_overnight")
    assert reasons["000660"] == ("KRX_0900_OPEN_EXIT", "anchor_overnight")
    assert reasons["035420"] == ("HARD_TIMEOUT_1521", "all_weather")


def test_feed_1530_daily_close_auction_fallback_respects_collar_cap(tmp_path: Path) -> None:
    """When an NXT stock's 1m parquet ends at 15:19 (no 15:30 row), fallback settles 15:20 auction BUY."""
    d = date(2025, 9, 25)
    day_dir = tmp_path / "20250925"
    day_dir.mkdir(parents=True)
    # Build two stocks ending at 15:19, plus one dummy market close marker at 15:30
    import pandas as pd

    pd.DataFrame(
        [
            {
                "symbol": "035420",
                "timestamp": datetime(2025, 9, 25, 9, 0, 0),
                "open": 10000.0,
                "high": 10000.0,
                "low": 10000.0,
                "close": 10000.0,
                "volume": 10,
                "turnover": 100000.0,
                "vwap": 10000.0,
                "is_premarket": False,
            },
            {
                "symbol": "035420",
                "timestamp": datetime(2025, 9, 25, 15, 19, 0),
                "open": 10000.0,
                "high": 10000.0,
                "low": 10000.0,
                "close": 10000.0,
                "volume": 10,
                "turnover": 100000.0,
                "vwap": 10000.0,
                "is_premarket": False,
            },
        ]
    ).to_parquet(day_dir / "035420.parquet", index=False)
    pd.DataFrame(
        [
            {
                "symbol": "042700",
                "timestamp": datetime(2025, 9, 25, 9, 0, 0),
                "open": 20000.0,
                "high": 20000.0,
                "low": 20000.0,
                "close": 20000.0,
                "volume": 10,
                "turnover": 200000.0,
                "vwap": 20000.0,
                "is_premarket": False,
            },
            {
                "symbol": "042700",
                "timestamp": datetime(2025, 9, 25, 15, 19, 0),
                "open": 20000.0,
                "high": 20000.0,
                "low": 20000.0,
                "close": 20000.0,
                "volume": 10,
                "turnover": 200000.0,
                "vwap": 20000.0,
                "is_premarket": False,
            },
        ]
    ).to_parquet(day_dir / "042700.parquet", index=False)
    pd.DataFrame(
        [
            {
                "symbol": "999990",
                "timestamp": datetime(2025, 9, 25, 15, 30, 0),
                "open": 1000.0,
                "high": 1000.0,
                "low": 1000.0,
                "close": 1000.0,
                "volume": 1,
                "turnover": 1000.0,
                "vwap": 1000.0,
                "is_premarket": False,
            },
        ]
    ).to_parquet(day_dir / "999990.parquet", index=False)

    closes_map = {
        "035420": 10040.0,
        "042700": 20200.0,
    }  # 035420 within +0.5% cap; 042700 (+1.0%) exceeds cap
    feed = BacktestRealtimeFeed(
        data_dir=str(tmp_path),
        start_date=d,
        end_date=d,
        close_price_fallback_fn=lambda dt_d, sym: closes_map.get(sym, 0.0),
    )
    broker = BacktestBrokerAdapter(initial_capital=10_000_000.0)
    _run(feed.subscribe("035420", True))
    _run(feed.subscribe("042700", True))
    _run(
        broker.submit_order(
            OrderRequest(
                "035420",
                OrderSide.BUY,
                OrderType.LIMIT,
                100,
                10050.0,
                "AUCTION_CLOSE_BETTING",
                datetime(2025, 9, 25, 15, 20, 0),
                is_auction=True,
            )
        )
    )
    _run(
        broker.submit_order(
            OrderRequest(
                "042700",
                OrderSide.BUY,
                OrderType.LIMIT,
                100,
                20100.0,
                "AUCTION_CLOSE_BETTING",
                datetime(2025, 9, 25, 15, 20, 0),
                is_auction=True,
            )
        )
    )

    async def _pump():
        async for ev in feed.stream_events(d, d):
            if isinstance(ev, BarCloseEvent):
                broker.on_bar(ev.bar)

    _run(_pump())
    assert broker.get_position("035420") is not None
    assert broker.get_position("035420").avg_price == 10040.0
    assert broker.get_position("042700") is None
    assert broker._reserved_cash == 0.0


def test_anchor_breakout_v4_filters_single_slot_sizing_and_nxt7_tp() -> None:
    """Verifies Anchor Breakout v4 filters (r60>=0.98, to>=50B), +1% collar, 80% 1-slot cap, simple notional, and +7% NXT TP."""
    d1, d2 = date(2026, 11, 25), date(2026, 11, 26)
    dt1 = datetime(2026, 11, 25, 15, 20, 0)
    args = argparse.Namespace(strategy="anchor_overnight", capital=10_000_000.0, slots=2)
    strat = build_v4_strategies(args, "pessimistic")[0]
    strat.on_day_open(
        d1, cash=20_000_000.0
    )  # Fixed simple notional: must remain capped at 10M total_capital

    c_low_r60 = ScreenerCandidate(
        "005930",
        as_of=dt1,
        turnover=120e9,
        turnover_rank=1,
        day_open=46_500.0,
        day_high=50_200.0,
        day_low=46_400.0,
        current_price=50_000.0,
        prev_close=45_000.0,
        change_pct=11.11,
        body_ret=7.53,
        upper_shadow=0.04,
        ratio_60d=0.95,
        is_nxt_eligible=True,
    )
    c_low_to = ScreenerCandidate(
        "000660",
        as_of=dt1,
        turnover=40e9,
        turnover_rank=2,
        day_open=46_500.0,
        day_high=50_200.0,
        day_low=46_400.0,
        current_price=50_000.0,
        prev_close=45_000.0,
        change_pct=11.11,
        body_ret=7.53,
        upper_shadow=0.04,
        ratio_60d=1.01,
        is_nxt_eligible=True,
    )
    c_valid = ScreenerCandidate(
        "035420",
        as_of=dt1,
        turnover=100e9,
        turnover_rank=3,
        day_open=46_500.0,
        day_high=50_200.0,
        day_low=46_400.0,
        current_price=50_000.0,
        prev_close=45_000.0,
        change_pct=11.11,
        body_ret=7.53,
        upper_shadow=0.04,
        ratio_60d=0.99,
        is_nxt_eligible=True,
    )
    selected = strat.scanner.select_from_screener([c_low_r60, c_low_to, c_valid])
    assert [c.symbol for c in selected] == ["035420"]

    # +1.0% collar on 50,000 -> 50,500; 1-candidate 80% slot notional = 8,000,000 KRW (even with 20M cash)
    sig_single = strat.entry.evaluate_screener_entry(c_valid, dt1, slot_notional=8_000_000.0)
    assert sig_single is not None and sig_single.collar_cap_price == 50_500.0
    assert sig_single.target_notional == 8_000_000.0
    qty_single = strat.compute_order_quantity(
        sig_single.collar_cap_price,
        available_cash=20_000_000.0,
        target_notional=sig_single.metadata.get("slot_notional_override"),
    )
    assert qty_single == int(8_000_000.0 // (50_500.0 * 1.002))
    assert strat.compute_order_quantity(
        50_500.0, available_cash=20_000_000.0, target_notional=15_000_000.0
    ) == int(10_000_000.0 // (50_500.0 * 1.002))

    # 2-candidate 50/50 split uses 5,000,000 KRW per slot
    qty_dual = strat.compute_order_quantity(50_500.0, available_cash=10_000_000.0)
    assert qty_dual == int(5_000_000.0 // (50_500.0 * 1.002))

    # NXT 08:00 TP threshold is +7.0% (53,500): +4% (52,000) does NOT fire; +7% (53,500) fires
    strat.on_day_open(d2, session=SessionSchedule(d2, market_open_time=time(9, 0)))
    pos = Position(
        "035420",
        quantity=100,
        avg_price=50_000.0,
        current_price=50_000.0,
        entry_dt=datetime(2026, 11, 25, 15, 30, 0),
        metadata={"is_nxt_eligible": True},
    )
    strat.exit_policy.on_position_opened(pos)
    assert (
        strat.exit_policy.evaluate_exit(
            pos,
            bar=MinuteBar(
                "035420",
                datetime(2026, 11, 26, 8, 5, 0),
                51_500.0,
                52_000.0,
                51_000.0,
                51_800.0,
                50,
                is_premarket=True,
            ),
        )
        is None
    )
    tp_sig = strat.exit_policy.evaluate_exit(
        pos,
        bar=MinuteBar(
            "035420",
            datetime(2026, 11, 26, 8, 10, 0),
            53_500.0,
            53_800.0,
            53_200.0,
            53_600.0,
            50,
            is_premarket=True,
        ),
    )
    assert tp_sig is not None and tp_sig.target_price == 53_500.0 and tp_sig.exchange == "NXT"
    # Verify polymorphic planned_live_exit_actions schedules NXT TP at 08:00 and KRX MARKET open auction at 08:49:30
    nxt_actions = strat.exit_policy.planned_live_exit_actions(
        {"035420": pos}, datetime(2026, 11, 26, 8, 0, 0)
    )
    assert len(nxt_actions) == 1 and nxt_actions[0][0].exchange == "NXT" and not nxt_actions[0][1]
    assert (
        strat.exit_policy.planned_live_exit_actions(
            {"035420": pos}, datetime(2026, 11, 26, 8, 1, 0)
        )
        == []
    )
    krx_actions = strat.exit_policy.planned_live_exit_actions(
        {"035420": pos}, datetime(2026, 11, 26, 8, 49, 30)
    )
    assert (
        len(krx_actions) == 1 and krx_actions[0][0].exchange == "KRX" and krx_actions[0][1] is True
    )


def test_anchor_regime_adaptive_bull_mild_bleed_panic() -> None:
    """Verifies BULL, MILD_UP, BLEED (skip non-BO), and PANIC regimes plus alloc_frac cap."""
    d1, dt1 = date(2026, 11, 25), datetime(2026, 11, 25, 15, 20, 0)
    args = argparse.Namespace(strategy="anchor_overnight", capital=10_000_000.0, slots=2)
    strat = build_v4_strategies(args, "pessimistic")[0]

    def _cand(
        sym: str,
        rk: int,
        chg: float,
        body: float = 1.5,
        to: float = 120e9,
        r60: float = 0.94,
        gap: float = 0.5,
    ) -> ScreenerCandidate:
        pc = 50_000.0
        px = pc * (1.0 + chg / 100.0)
        op = px / (1.0 + body / 100.0) if gap == 0.5 else pc * (1.0 + gap / 100.0)
        return ScreenerCandidate(
            sym,
            as_of=dt1,
            turnover=to,
            turnover_rank=rk,
            day_open=op,
            day_high=px * 1.002,
            day_low=min(op, px) * 0.99,
            current_price=px,
            prev_close=pc,
            change_pct=chg,
            body_ret=body,
            upper_shadow=0.05,
            ratio_60d=r60,
            is_nxt_eligible=True,
        )

    # 1. BULL (mkt_med >= +1.0%): picks Top-5 Green Leader at 80% 1-slot / 50% 2-slot
    strat.on_day_open(d1)
    bull_cands = [_cand(f"0000{i}0", i, 2.0) for i in range(1, 6)]
    sel_bull = strat.scanner.select_from_screener(bull_cands)
    assert len(sel_bull) == 2 and all(
        c.metadata["regime"] == "BULL_LEADER" and c.metadata["alloc_frac"] == 0.50 for c in sel_bull
    )

    # 2. MILD_UP (0 <= mkt_med < +1.0%): conservative 35% leader sizing
    strat.on_day_open(d1)
    mild_cands = [_cand("000010", 1, 2.5, body=1.8)] + [
        _cand(f"0000{i}0", i, 0.3, body=-0.2) for i in range(2, 6)
    ]
    sel_mild = strat.scanner.select_from_screener(mild_cands)
    assert (
        len(sel_mild) == 1
        and sel_mild[0].metadata["regime"] == "MILD_LEADER"
        and sel_mild[0].metadata["alloc_frac"] == 0.35
    )

    # 3. BLEED (-1.5 < mkt_med < 0.0%): skips non-breakouts, keeps A+ Breakout at 60%
    strat.on_day_open(d1)
    bleed_cands = [_cand("000010", 1, 2.5, body=1.5)] + [
        _cand(f"0000{i}0", i, -0.8, body=-0.5) for i in range(2, 6)
    ]
    assert strat.scanner.select_from_screener(bleed_cands) == []
    strat.on_day_open(d1)
    bleed_bo = [_cand("000010", 1, 11.0, body=7.0, r60=1.01)] + [
        _cand(f"0000{i}0", i, -0.8, body=-0.5) for i in range(2, 6)
    ]
    sel_bo = strat.scanner.select_from_screener(bleed_bo)
    assert (
        len(sel_bo) == 1
        and sel_bo[0].metadata["regime"] == "BLEED_BO"
        and sel_bo[0].metadata["alloc_frac"] == 0.60
    )

    # 4. PANIC (mkt_med <= -1.5%): rejects green chasers and deep dips; picks reversal only at 35%
    strat.on_day_open(d1)
    panic_cands = [
        _cand("000010", 1, 4.0, body=2.0, gap=2.0),  # green chaser rejected in PANIC
        _cand("000020", 2, 0.5, body=2.5, gap=-2.0, to=150e9),  # gap-down intraday reversal
        _cand("000030", 3, -6.5, body=-4.0, gap=-2.5, to=200e9),  # deep liquid dip (removed)
        _cand("000040", 4, -2.5, body=-1.5, to=60e9),
        _cand("000050", 5, -3.0, body=-2.0, to=60e9),
    ]
    sel_panic = strat.scanner.select_from_screener(panic_cands)
    assert [c.symbol for c in sel_panic] == ["000020"]
    assert all(
        c.metadata["regime"] == "PANIC" and c.metadata["alloc_frac"] == 0.35 for c in sel_panic
    )


def test_sync_open_orders_recovers_missed_1530_fill_and_scoped_external_isolation(
    tmp_path: Path,
) -> None:
    """sync_open_orders detects missed WS 15:30 fill, preserves strategy_id, and solo ScopedBroker isolates external holdings."""
    from config.settings import Settings

    t0 = datetime(2026, 12, 1, 15, 20, 0)
    t_sync = datetime(2026, 12, 1, 15, 30, 5)
    t_next = datetime(2026, 12, 2, 8, 49, 30)

    class _MockClock(KisLiveClock):
        def __init__(self) -> None:
            self._dt = t0

        def now(self) -> datetime:
            return self._dt

    class _MockClient:
        def __init__(self) -> None:
            self.orders_submitted: list[tuple] = []

        def order_cash_buy(self, sym, qty, px, ord_dvsn, exch):
            return {"rt_cd": "0", "output": {"ODNO": "AUC1", "KRX_FWDG_ORD_ORGNO": "91252"}}

        def inquire_daily_ccld(self, order_no=None, symbol="", ccld_dvsn="00"):
            return [
                {
                    "odno": "AUC1",
                    "pdno": "005930",
                    "ord_qty": "10",
                    "tot_ccld_qty": "10",
                    "avg_prvs": "50000",
                    "rmn_qty": "0",
                    "sll_buy_dvsn_cd": "02",
                    "excg_id_dvsn_cd": "KRX",
                }
            ]

        def get_balance(self):
            return {
                "summary": {"dnca_tot_amt": "10000000", "tot_evlu_amt": "10000000"},
                "holdings": [
                    {"pdno": "005930", "hldg_qty": "10", "pchs_avg_pric": "50000", "prpr": "50000"},
                    {
                        "pdno": "035420",
                        "hldg_qty": "5",
                        "pchs_avg_pric": "200000",
                        "prpr": "201000",
                    },
                ],
            }

        def inquire_psbl_order(self, symbol="005930", price=0, order_type="01"):
            return {"ord_psbl_cash": "9500000"}

    clock = _MockClock()
    broker = KisLiveBrokerAdapter(
        cfg=Settings(env="real"),
        client=_MockClient(),
        clock=clock,
        venue=KisVenueResolver({"005930"}),
    )
    store = JsonPositionStore(tmp_path / "ledger.json")
    scoped = ScopedBrokerAdapter(broker, strategy_id="anchor_overnight")
    seen: list[OrderEvent] = []
    scoped.on_execution_event(seen.append)

    _run(
        scoped.submit_order(
            OrderRequest(
                "005930",
                OrderSide.BUY,
                OrderType.LIMIT,
                10,
                50_500.0,
                tag="AUCTION_CLOSE_BETTING",
                created_at=t0,
                exchange="KRX",
                is_auction=True,
            )
        )
    )
    clock._dt = t_sync
    broker._positions["035420"] = Position(
        "035420",
        5,
        200_000.0,
        201_000.0,
        entry_dt=datetime(2026, 11, 25, 10, 0, 0),
        strategy_id="external",
    )
    _run(scoped.sync_open_orders())
    assert any(
        e.order_id == "AUC1"
        and e.status == OrderStatus.FILLED
        and e.strategy_id == "anchor_overnight"
        for e in seen
    )
    assert broker.get_balance().cash == pytest.approx(
        9_500_000.0
    )  # authoritative ord_psbl_cash, not D+0 dnca_tot_amt
    assert (
        scoped.get_position("005930") is not None
        and scoped.get_position("005930").strategy_id == "anchor_overnight"
    )
    assert scoped.get_position("035420") is None  # external holding completely isolated

    store.save(broker.get_positions())
    loaded = store.load()
    assert any(
        p.symbol == "005930" and p.strategy_id == "anchor_overnight" for p in loaded.values()
    )

    # Solo exit_policy rollback retry capped at 3 attempts at 08:49:30
    ep = AnchorOvernightExitV4()
    ep.on_day_open(t_next.date())
    p_nxt = Position(
        "005930",
        10,
        50_000.0,
        50_000.0,
        entry_dt=t_sync,
        strategy_id="anchor_overnight",
        metadata={"is_nxt_eligible": True},
    )
    for _ in range(3):
        acts = ep.planned_live_exit_actions({"005930": p_nxt}, t_next)
        assert len(acts) == 1 and acts[0][1] is True
        ep.rollback_live_exit("005930", is_krx_open=True)
    assert ep.planned_live_exit_actions({"005930": p_nxt}, t_next) == []


def test_stale_parquet_forces_live_60d_feature_loader_isolation_and_futures_sell_fees(
    tmp_path: Path,
) -> None:
    """Verifies stale parquet fallback to KIS get_daily_bars, feature_loader cross-symbol h60 isolation, and CME NQ SELL fees."""
    import pandas as pd

    from core.dynamic_features import DynamicFeatureProvider
    from v4.adapters.backtest.feature_loader import populate_features_and_prev_closes

    # 1. Cross-symbol prev_60d_high isolation in feature_loader
    df = pd.DataFrame(
        [
            {
                "date": "2026-01-02",
                "symbol": "000010",
                "high": 999_000.0,
                "low": 900_000.0,
                "close": 950_000.0,
                "prev_close": 900_000.0,
                "turnover": 1e11,
                "adto20": 1e11,
            },
            {
                "date": "2026-01-05",
                "symbol": "000010",
                "high": 800_000.0,
                "low": 750_000.0,
                "close": 780_000.0,
                "prev_close": 950_000.0,
                "turnover": 1e11,
                "adto20": 1e11,
            },
            {
                "date": "2026-01-02",
                "symbol": "000020",
                "high": 10_000.0,
                "low": 9_000.0,
                "close": 9_500.0,
                "prev_close": 9_000.0,
                "turnover": 1e11,
                "adto20": 1e11,
            },
            {
                "date": "2026-01-05",
                "symbol": "000020",
                "high": 11_000.0,
                "low": 9_500.0,
                "close": 10_500.0,
                "prev_close": 9_500.0,
                "turnover": 1e11,
                "adto20": 1e11,
            },
        ]
    )
    h60_map: dict[str, dict[str, float]] = {}
    populate_features_and_prev_closes(
        df, DynamicFeatureProvider(), {}, prev_60d_high_by_date=h60_map
    )
    assert "000020" not in h60_map.get("2026-01-02", {})
    assert h60_map["2026-01-05"]["000020"] == 10_000.0  # NEVER 999,000 from 000010

    # 2. Stale parquet on KisMarketDataAdapter zeroes prev_60d_high -> forces get_daily_bars
    stale_pq = tmp_path / "daily_bars_2y.parquet"
    df.to_parquet(stale_pq, index=False)
    mdata = KisMarketDataAdapter(nxt_file=None, daily_file=str(stale_pq))
    feats = _run(mdata.get_symbol_features(date(2026, 12, 2)))
    assert all(f.prev_60d_high == 0.0 for f in feats.values())

    class _LiveBarsClient:
        def __init__(self) -> None:
            self.calls = 0

        def get_volume_rank(self, *a, **kw):
            return [
                {
                    "mksc_shrn_iscd": "005930",
                    "hts_kor_isnm": "삼성전자",
                    "_tot_to": 300e9,
                    "stck_prpr": "55000",
                }
            ]

        def get_current_price(self, sym, m):
            return {
                "stck_oprc": "50000",
                "stck_hgpr": "55500",
                "stck_lwpr": "49800",
                "stck_prpr": "55000",
                "stck_sdpr": "49000",
            }

        def get_daily_bars(self, sym, days=90, market_div="J"):
            self.calls += 1
            return [
                {"stck_bsop_date": "20261202", "stck_hgpr": "999999"},
                {"stck_bsop_date": "20261201", "stck_hgpr": "54000"},
            ]

    lc = _LiveBarsClient()
    cands = _run(KisScreenerAdapter(lc, mdata).scan_universe(datetime(2026, 12, 2, 15, 20, 0)))
    assert lc.calls == 1 and len(cands) == 1 and cands[0].prev_60d_high == 54_000.0

    # 3. BacktestBrokerAdapter with cme_nq_rules: $20/pt multiplier and $2.10/contract round-trip fees
    nq = cme_nq_rules(commission_per_contract=2.10)
    b_nq = BacktestBrokerAdapter(initial_capital=1_000_000.0, slippage_rate=0.0, market_rules=nq)
    _run(
        b_nq.submit_order(
            OrderRequest(
                "NQ",
                OrderSide.BUY,
                OrderType.MARKET,
                2,
                20_000.0,
                created_at=datetime(2026, 11, 25, 18, 0),
                exchange="CME",
                asset_class="US_FUTURE",
            )
        )
    )
    _run(
        b_nq.submit_order(
            OrderRequest(
                "NQ",
                OrderSide.SELL,
                OrderType.MARKET,
                2,
                20_010.0,
                created_at=datetime(2026, 11, 25, 19, 0),
                exchange="CME",
                asset_class="US_FUTURE",
            )
        )
    )
    tr = b_nq.get_completed_trades()[-1]
    assert tr.gross_pnl == pytest.approx(400.0)  # 10 pts * $20 * 2 contracts
    assert tr.net_pnl == pytest.approx(400.0 - 8.40)  # $2.10 * 2 buy + $2.10 * 2 sell

    # 4. KisConditionSearchAdapter drops preferred stock (e.g. 006345 대원전선우) while keeping common stock
    from v4.adapters.kis.condition_search import KisConditionSearchAdapter

    class _CondClient:
        def get_condition_search_result(self, seq="0"):
            return [
                {
                    "code": "006345",
                    "name": "대원전선우",
                    "open": "9770",
                    "low": "9770",
                    "price": "9900",
                    "trade_amt": "1167828",
                },
                {
                    "code": "005930",
                    "name": "삼성전자",
                    "open": "50000",
                    "low": "49800",
                    "price": "51000",
                    "trade_amt": "1500000",
                },
            ]

    cond_adp = KisConditionSearchAdapter(client=_CondClient(), nxt_file=None)
    polled = _run(cond_adp.poll_candidates(datetime(2026, 12, 3, 9, 1, 0)))
    assert [c.symbol for c in polled] == ["005930"]
