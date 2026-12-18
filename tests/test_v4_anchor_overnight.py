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
from v4.strategy.anchor_scanner import compute_score_alpha1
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
    Day 2 restart at 07:55: ledger restores Day 1 entry_dt -> 08:00 pulse is inert (no premarket
    intervention); 08:50 pulse reserves both carried exits into the opening call
    (KRX_OPEN_AUCTION_RESERVE_EXIT) -> 09:01 all_weather breakout -> 15:15 timeout.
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
        MinutePulseEvent(
            datetime(2026, 11, 26, 8, 0, 0)
        ),  # premarket pulse: no intervention for either leg
        MinutePulseEvent(
            datetime(2026, 11, 26, 8, 52, 0)
        ),  # before the 08:55 reservation window: still inert
        MinutePulseEvent(
            datetime(2026, 11, 26, 8, 55, 0)
        ),  # opening-call reservation window: both carried exits reserve here
        TickEvent(
            "005930",
            datetime(2026, 11, 26, 9, 0, 5),
            price=50_100.0,
            volume=100,
            cum_turnover=3_000_000_000.0,
            day_open=49_000.0,
            krx_day_open=49_000.0,
            krx_day_low=49_000.0,
            tr_id="H0STCNT0",
        ),  # 005930 already reserved at 08:55; tick is MTM only
        TickEvent(
            "000660",
            datetime(2026, 11, 26, 9, 0, 6),
            price=100_500.0,
            volume=100,
            cum_turnover=3_000_000_000.0,
            day_open=100_500.0,
            krx_day_open=100_500.0,
            krx_day_low=100_500.0,
            tr_id="H0STCNT0",
        ),  # 000660 also reserved at 08:55; tick is MTM only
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
            datetime(2026, 11, 26, 9, 30, 0)
        ),  # no-op: both anchor legs already exited via the opening-call reservation
        MinutePulseEvent(
            datetime(2026, 11, 26, 15, 15, 0)
        ),  # all_weather hard_timeout=15:15 liquidation
    ]
    feed2 = _SimFeed(events_day2)
    clock2 = _SimClock(datetime(2026, 11, 26, 7, 55, 0))
    # Day-2 MARKET sells settle at sig.target_price with 0.35% slippage (non-auction); the
    # gap-deciding prices arrive via krx_day_open on the 09:00 ticks above, so only the
    # exit reasons/strategy ids are asserted below -- never the slipped fill prices.
    broker_day2.latest_prices.update({"005930": 50_100.0, "000660": 100_500.0, "035420": 209_000.0})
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
    assert reasons["005930"] == ("KRX_OPEN_AUCTION_RESERVE_EXIT", "anchor_overnight")
    assert reasons["000660"] == ("KRX_OPEN_AUCTION_RESERVE_EXIT", "anchor_overnight")
    assert reasons["035420"] == ("HARD_TIMEOUT_1521", "all_weather")


def test_nxt_tick_krx_open_from_j_quote_not_tick_price_pollution() -> None:
    """NXT tick (`krx_day_open=0`) must not record `tick.price` as the KRX open.

    The authoritative J quote arrives via injected `get_krx_open_price`
    (retried on the next tick after a None), while a J tick carrying
    `krx_day_open` is recorded directly with no REST call.
    """

    class _Clock:
        def __init__(self) -> None:
            self._dt = datetime(2026, 11, 26, 7, 55, 0)

        def now(self) -> datetime:
            return self._dt

        def sync_time(self, dt: datetime) -> None:
            self._dt = dt

        async def sleep(self, seconds: float) -> None:
            pass

    class _Mdata:
        async def get_session_schedule(self, d: date) -> SessionSchedule:
            return SessionSchedule(d, time(9, 0), time(15, 30))

        async def get_symbol_features(self, d: date) -> dict[str, SymbolFeatures]:
            return {}

        async def get_prev_closes(self, d: date) -> dict[str, float]:
            return {}

    class _Feed(IRealtimeFeedPort):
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

    class _FakeCond:
        def __init__(self) -> None:
            self.krx_open_calls: list[str] = []
            self._attempts = 0

        async def get_krx_open_price(self, symbol: str, as_of: datetime) -> float | None:
            self.krx_open_calls.append(symbol)
            if symbol != "005930":
                return None  # only the NXT symbol confirms via the quote
            self._attempts += 1
            # First J quote not ready yet -> pulse resolution retries next pulse.
            return None if self._attempts == 1 else 49_000.0

    d2 = date(2026, 11, 26)
    args = argparse.Namespace(
        strategy="anchor_overnight", capital=10_000_000.0, slots=2, anchor_hold_minutes=30
    )
    strat = build_v4_strategies(args, "pessimistic")[0]
    strat.on_day_open(d2, session=SessionSchedule(d2, market_open_time=time(9, 0)))
    exit_policy = strat.exit_policy
    assert isinstance(exit_policy, AnchorOvernightExitV4)

    broker = BacktestBrokerAdapter(initial_capital=10_000_000.0, execution_mode="pessimistic")
    broker.positions["005930"] = Position(
        "005930",
        quantity=100,
        avg_price=50_000.0,
        current_price=50_000.0,
        entry_dt=datetime(2026, 11, 25, 15, 30, 0),
        strategy_id="anchor_overnight",
        metadata={"is_nxt_eligible": True},
    )
    broker.positions["000660"] = Position(
        "000660",
        quantity=10,
        avg_price=100_000.0,
        current_price=100_000.0,
        entry_dt=datetime(2026, 11, 25, 15, 30, 0),
        strategy_id="anchor_overnight",
        metadata={"is_nxt_eligible": False},
    )
    broker.latest_prices.update({"005930": 51_200.0, "000660": 100_500.0})
    cond = _FakeCond()
    runner = UnifiedTradingRunner(
        strat,
        _Clock(),
        _Mdata(),
        cond,
        _Feed([]),
        ScopedBrokerAdapter(broker, strat.strategy_id, drive_mtm=True),
        DailyRiskGuard(max_daily_loss=10_000_000.0, max_consecutive_losses=999),
        is_live_tick_driven=True,
    )
    runner._market_open_time = time(9, 0)

    # NXT tick 1: tick.price (51,000 > avg) would falsely signal gap>=0 if recorded.
    # The tick path never awaits REST: nothing recorded, no exit, no REST call.
    _run(
        runner._handle_tick(
            TickEvent(
                "005930",
                datetime(2026, 11, 26, 9, 0, 1),
                price=51_000.0,
                volume=100,
                tr_id="H0UNCNT0",
            )
        )
    )
    assert exit_policy.recorded_open_price("005930") is None
    assert broker.get_position("005930") is not None
    assert broker.get_completed_trades() == []
    assert cond.krx_open_calls == []  # tick path must not call REST

    # Minute pulse 09:01: J quote attempt 1 returns None -> still unrecorded,
    # retried on the next pulse (not the next tick). The pulse also probes
    # the other carried symbol (000660) once per minute.
    _run(runner._handle_minute_pulse(MinutePulseEvent(datetime(2026, 11, 26, 9, 1, 0))))
    assert exit_policy.recorded_open_price("005930") is None
    assert cond.krx_open_calls.count("005930") == 1

    # NXT tick 2 (09:01:30): still no REST on the tick path.
    _run(
        runner._handle_tick(
            TickEvent(
                "005930",
                datetime(2026, 11, 26, 9, 1, 30),
                price=51_200.0,
                volume=100,
                tr_id="H0UNCNT0",
            )
        )
    )
    assert cond.krx_open_calls.count("005930") == 1
    assert exit_policy.recorded_open_price("005930") is None

    # Minute pulse 09:02: J quote (49,000 < avg -> gap<0 hold) recorded,
    # never tick.price. One REST attempt per symbol per minute.
    _run(runner._handle_minute_pulse(MinutePulseEvent(datetime(2026, 11, 26, 9, 2, 0))))
    assert exit_policy.recorded_open_price("005930") == 49_000.0
    assert broker.get_position("005930") is not None  # gap<0: held until hold expiry
    assert broker.get_completed_trades() == []
    assert cond.krx_open_calls.count("005930") == 2  # None retried on next pulse

    # J tick (krx_day_open > 0): recorded directly, no REST call, gap>=0 exits now.
    _run(
        runner._handle_tick(
            TickEvent(
                "000660",
                datetime(2026, 11, 26, 9, 0, 3),
                price=100_400.0,
                volume=100,
                day_open=100_500.0,
                krx_day_open=100_500.0,
                krx_day_low=100_500.0,
                tr_id="H0STCNT0",
            )
        )
    )
    assert exit_policy.recorded_open_price("000660") == 100_500.0
    # J tick records directly: no new REST probe for 005930 on the tick path.
    assert cond.krx_open_calls.count("005930") == 2
    trades = broker.get_completed_trades()
    assert len(trades) == 1
    assert trades[0].symbol == "000660" and trades[0].exit_reason == "KRX_OPEN_GAP_EXIT"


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
    """Verifies the regime scanner gates (rank<=20, TO>=50B, ratio60d>=0.98,
    change<=+22%), +1% collar, fixed 5M-per-symbol sizing, and the
    premarket no-intervention gap-hold exit."""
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
    # Regime scanner (46ffa0b): ratio_60d >= 0.98 gates breakout (0.95 drops out);
    # 000660 (TO 40B) drops out of the pool. Median change +11.11% -> BREAKOUT.
    assert [c.symbol for c in selected] == ["035420"]
    assert selected[0].metadata.get("regime") == "BREAKOUT"

    # +1.0% collar on 50,000 -> 50,500; fixed 5,000,000 KRW per symbol regardless of cash.
    sig_single = strat.entry.evaluate_screener_entry(c_valid, dt1)
    assert sig_single is not None and sig_single.collar_cap_price == 50_500.0
    assert sig_single.target_notional == 5_000_000.0
    qty_single = strat.compute_order_quantity(
        sig_single.collar_cap_price,
        available_cash=20_000_000.0,
        target_notional=sig_single.target_notional,
    )
    assert qty_single == int(5_000_000.0 // (50_500.0 * 1.002))
    assert strat.compute_order_quantity(
        50_500.0, available_cash=20_000_000.0, target_notional=15_000_000.0
    ) == int(10_000_000.0 // (50_500.0 * 1.002))

    # Upper-limit exclusion: the scanner's +22% legacy cap is now F1 +28%, and
    # the entry guard rejects any collar above the tick-floored legal limit
    # (prev_close * 1.30). Near-limit-up candidates are filtered at selection;
    # direct entry evaluation is still blocked by the guard.
    c_limit = ScreenerCandidate(
        "001120",
        as_of=dt1,
        turnover=100e9,
        turnover_rank=3,
        day_open=46_500.0,
        day_high=64_800.0,
        day_low=46_400.0,
        current_price=64_800.0,
        prev_close=50_000.0,
        change_pct=29.6,
        body_ret=39.35,
        upper_shadow=0.04,
        ratio_60d=0.99,
        is_nxt_eligible=True,
    )
    assert [c.symbol for c in strat.scanner.select_from_screener([c_limit])] == []
    # Entry guard: collar 65,400 > legal limit 65,000 -> no signal (APBK0406 parity).
    assert strat.entry.evaluate_screener_entry(c_limit, dt1) is None

    # Premarket no-intervention: even a +7.6% premarket bar produces no exit, and no TP price exists.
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
    assert pos.take_profit_price == 0.0
    assert (
        strat.exit_policy.evaluate_exit(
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
        is None
    )
    assert pos.take_profit_price == 0.0
    # Planned live exits never fire premarket: 08:00 and 08:49:30 both stay empty.
    assert (
        strat.exit_policy.planned_live_exit_actions(
            {"035420": pos}, datetime(2026, 11, 26, 8, 0, 0)
        )
        == []
    )
    assert (
        strat.exit_policy.planned_live_exit_actions(
            {"035420": pos}, datetime(2026, 11, 26, 8, 49, 30)
        )
        == []
    )


def test_anchor_regime_adaptive_bull_mild_bleed_panic() -> None:
    """Verifies the restored regime scanner (46ffa0b): BULL/BLEED breakout via
    alpha1, LEADER fallback, and PANIC reversal buckets keyed on the rank<=20
    median change; the +22% cap keeps limit-up names out of every bucket."""
    d1, dt1 = date(2026, 11, 25), datetime(2026, 11, 25, 15, 20, 0)
    args = argparse.Namespace(strategy="anchor_overnight", capital=10_000_000.0, slots=2)
    strat = build_v4_strategies(args, "pessimistic")[0]

    def _cand(
        sym: str,
        rk: int,
        chg: float,
        body: float = 7.0,
        to: float = 120e9,
        r60: float = 1.0,
        shadow: float = 0.04,
    ) -> ScreenerCandidate:
        pc = 50_000.0
        px = pc * (1.0 + chg / 100.0)
        op = px / (1.0 + body / 100.0)
        return ScreenerCandidate(
            sym,
            as_of=dt1,
            turnover=to,
            turnover_rank=rk,
            day_open=op,
            day_high=px * 1.005,
            day_low=min(op, px) * 0.99,
            current_price=px,
            prev_close=pc,
            change_pct=chg,
            body_ret=body,
            upper_shadow=shadow,
            ratio_60d=r60,
            is_nxt_eligible=True,
        )

    # 1. Bullish cross-section (median +7.0%): BREAKOUT bucket via alpha1 under
    # the F1 defaults (top10 min +5%). 000030 drops on ratio_60d=0.96 < 0.98.
    strat.on_day_open(d1)
    baseline = [
        _cand("000010", 1, 8.0, body=9.0, r60=0.98, shadow=0.02),
        _cand("000020", 2, 7.0, body=7.0, r60=1.00, shadow=0.04),
        _cand("000030", 3, 6.5, body=6.0, r60=0.96, shadow=0.06),
    ]
    sel_base = strat.scanner.select_from_screener(baseline)
    assert [c.symbol for c in sel_base] == ["000010", "000020"]
    assert sel_base[0].metadata.get("regime") == "BREAKOUT"
    assert sel_base[0].score == compute_score_alpha1(1, 0.02, 0.98, 9.0)
    # RT_A caps: BREAKOUT 7M/10M alloc_frac is stamped on selected candidates.
    assert sel_base[0].metadata.get("alloc_frac") == 0.7

    # 2. No breakout qualifier + median >= 0 -> LEADER fallback (rank<=5,
    # close_loc>=0.70). 005930-like candidate: change +3%, body +1%, closes high.
    strat.on_day_open(d1)
    leader = ScreenerCandidate(
        "000040",
        as_of=dt1,
        turnover=120e9,
        turnover_rank=1,
        day_open=50_000.0,
        day_high=52_000.0,
        day_low=49_500.0,
        current_price=51_500.0,
        prev_close=50_000.0,
        change_pct=3.0,
        body_ret=1.0,
        upper_shadow=0.02,
        ratio_60d=1.01,
        is_nxt_eligible=True,
    )
    fillers = [_cand(f"0000{i}0", i, 2.0, body=1.0, r60=1.0, shadow=0.05) for i in range(2, 6)]
    sel_ldr = strat.scanner.select_from_screener([leader, *fillers])
    # The rank-2 filler also closes high (close_loc>=0.70) and joins tier 2.
    assert [c.symbol for c in sel_ldr] == ["000040", "000020"]
    assert sel_ldr[0].metadata.get("regime") == "BULL_LEADER"

    # 3. Pool gates: rank>20 and turnover<50B never enter; body<5.5% still
    # qualifies via LEADER (rank<=5, close_loc>=0.70) behind the breakout tier.
    strat.on_day_open(d1)
    gated = [
        _cand("000040", 1, 9.0, body=5.4),  # body just below 5.5% -> leader fallback
        _cand("000050", 21, 9.0, body=9.0),  # rank 21 > 20 -> out of pool
        _cand("000060", 2, 9.0, body=9.0, to=49e9),  # turnover below 50B -> out
        _cand("000010", 3, 6.0, body=6.0),
        _cand("000020", 4, 5.5, body=5.5, r60=0.90, shadow=0.30),
    ]
    sel_gated = strat.scanner.select_from_screener(gated)
    # F1 top10 min +5%: 000010 (chg +6%) now qualifies BREAKOUT directly, so the
    # LEADER fallback never engages; 000040 (body 5.4%) stays out entirely.
    assert [c.symbol for c in sel_gated] == ["000010"]
    assert sel_gated[0].metadata.get("regime") == "BREAKOUT"

    # 4. Upper-limit cap: +29.6% name never selected in any bucket.
    strat.on_day_open(d1)
    hot = _cand("000070", 1, 29.6, body=12.0, r60=1.01, shadow=0.01)
    assert strat.scanner.select_from_screener([hot]) == []

    # 5. PANIC (median <= -1.5%): gap-down reversal bucket (REV-only).
    strat.on_day_open(d1)
    rev = ScreenerCandidate(
        "000080",
        as_of=dt1,
        turnover=150e9,
        turnover_rank=2,
        day_open=48_000.0,  # gap -4.0% vs prev_close
        day_high=52_500.0,
        day_low=47_500.0,
        current_price=52_000.0,
        prev_close=50_000.0,
        change_pct=4.0,
        body_ret=8.33,
        upper_shadow=0.10,
        ratio_60d=1.01,
        is_nxt_eligible=True,
    )
    panics = [rev] + [_cand(f"00009{i}", i + 2, -3.0, body=-1.0) for i in range(6)]
    sel_panic = strat.scanner.select_from_screener(panics)
    assert [c.symbol for c in sel_panic] == ["000080"]
    assert sel_panic[0].metadata.get("regime") == "PANIC"

    # 6. A lone rank-1 candidate closing high still qualifies via LEADER
    # (median falls back to 0.0 with <5 candidates -> MILD_LEADER).
    strat.on_day_open(d1)
    lone = strat.scanner.select_from_screener([_cand("000010", 1, 3.0, body=2.0)])
    assert [c.symbol for c in lone] == ["000010"]
    assert lone[0].metadata.get("regime") == "MILD_LEADER"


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

    # Solo exit_policy rollback retry: premarket planned actions stay empty; once the KRX
    # open is recorded with gap>=0 the planned exit fires. After 3 rapid
    # attempts are exhausted the exit is NOT permanently stuck: it re-enters
    # the loop on the 5-minute backoff cadence (review P1-3).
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
    t_open = datetime(2026, 12, 2, 9, 0, 0)
    assert ep.planned_live_exit_actions({"005930": p_nxt}, t_next) == []
    ep.note_regular_open_price("005930", t_open, 51_000.0)  # gap = +2.0% vs avg 50,000
    for _ in range(3):
        acts = ep.planned_live_exit_actions({"005930": p_nxt}, t_open)
        assert len(acts) == 1 and acts[0][1] is True
        assert acts[0][0].reason == "KRX_OPEN_GAP_EXIT" and acts[0][0].target_price == 51_000.0
        ep.rollback_live_exit("005930", is_krx_open=True, at=t_open)
    # Exhausted: same-minute pulses stay silent (5-min backoff) ...
    assert ep.planned_live_exit_actions({"005930": p_nxt}, t_open) == []
    assert ep.planned_live_exit_actions({"005930": p_nxt}, datetime(2026, 12, 2, 9, 4, 0)) == []
    # ... and the exit re-enters the loop at open+5m instead of being stuck.
    acts = ep.planned_live_exit_actions({"005930": p_nxt}, datetime(2026, 12, 2, 9, 5, 0))
    assert len(acts) == 1 and acts[0][0].reason == "KRX_OPEN_GAP_EXIT"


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


def test_get_krx_open_price_requires_positive_volume_and_current_price() -> None:
    """Live J-quote confirmation predicate (P0-1): `stck_oprc>0 AND acml_vol>0
    AND stck_prpr>0`. An `acml_vol=0` quote is a pre-trade/residual snapshot
    and must return None even when `stck_oprc` is positive."""
    from core.rate_limiter import RateLimiter
    from v4.adapters.kis.condition_search import KisConditionSearchAdapter

    quotes = iter(
        [
            {"stck_oprc": "50000", "acml_vol": "0", "stck_prpr": "51000"},  # untraded
            {"stck_oprc": "49001", "acml_vol": "10", "stck_prpr": "0"},  # no current price
            {"stck_oprc": "49001", "acml_vol": "10", "stck_prpr": "49010"},  # confirmed
        ]
    )

    class _QuoteClient:
        def get_current_price(self, symbol, market_div="J"):
            assert market_div == "J"
            return next(quotes)

    adp = KisConditionSearchAdapter(
        client=_QuoteClient(), nxt_file=None, rate_limiter=RateLimiter(rate=100.0, capacity=100.0)
    )
    as_of = datetime(2026, 11, 26, 9, 1, 0)
    assert _run(adp.get_krx_open_price("005930", as_of)) is None
    assert _run(adp.get_krx_open_price("005930", as_of)) is None
    assert _run(adp.get_krx_open_price("005930", as_of)) == 49001.0


def test_zero_volume_and_un_source_open_bars_do_not_lock_gap() -> None:
    """P0-2/P0-1: zero-volume placeholder bars and UN-origin (`kis_ws_un`)
    bars never record the KRX open; the first traded regular bar decides
    the gap sign (both directions)."""
    ep = AnchorOvernightExitV4()
    d2 = date(2026, 11, 26)
    ep.on_day_open(d2, execution_mode="pessimistic")

    def _pos(sym: str) -> Position:
        return Position(
            sym,
            100,
            50_000.0,
            50_000.0,
            entry_dt=datetime(2026, 11, 25, 15, 30, 0),
            strategy_id="anchor_overnight",
        )

    # Symbol A: zero-volume 09:00 bar (open=49,000 placeholder) must not lock;
    # the traded 09:01 bar (open=51,000) drives gap>=0 immediate exit.
    p_a = _pos("005930")
    assert (
        ep.evaluate_exit(
            p_a,
            bar=MinuteBar(
                "005930", datetime(2026, 11, 26, 9, 0), 49_000.0, 49_500.0, 48_800.0, 49_200.0, 0
            ),
        )
        is None
    )
    assert ep.recorded_open_price("005930") is None
    # UN-origin traded bar must not record either (kis_ws_un source).
    assert (
        ep.evaluate_exit(
            p_a,
            bar=MinuteBar(
                "005930",
                datetime(2026, 11, 26, 9, 0),
                49_000.0,
                49_500.0,
                48_800.0,
                49_200.0,
                100,
                source="kis_ws_un",
            ),
        )
        is None
    )
    assert ep.recorded_open_price("005930") is None
    sig = ep.evaluate_exit(
        p_a,
        bar=MinuteBar(
            "005930", datetime(2026, 11, 26, 9, 1), 51_000.0, 51_200.0, 50_900.0, 51_100.0, 100
        ),
    )
    assert sig is not None and sig.reason == "KRX_OPEN_GAP_EXIT" and sig.target_price == 51_100.0
    assert ep.recorded_open_price("005930") == 51_000.0

    # Symbol B (reverse): traded open below avg stays a hold (gap<0), and a
    # zero-volume bar before it recorded nothing.
    ep.on_day_open(d2, execution_mode="pessimistic")
    p_b = _pos("000660")
    assert (
        ep.evaluate_exit(
            p_b,
            bar=MinuteBar(
                "000660", datetime(2026, 11, 26, 9, 0), 51_000.0, 51_200.0, 50_900.0, 51_100.0, 0
            ),
        )
        is None
    )
    assert (
        ep.evaluate_exit(
            p_b,
            bar=MinuteBar(
                "000660", datetime(2026, 11, 26, 9, 1), 49_000.0, 49_500.0, 48_800.0, 49_200.0, 100
            ),
        )
        is None
    )
    assert ep.recorded_open_price("000660") == 49_000.0  # gap<0: held, not exited


def test_deep_gap_tier_exits_at_open_below_threshold() -> None:
    """Tiered hold (E1b): gaps at/below -5% exit immediately at the open;
    shallow negative gaps (-1.6%) still hold to open+30m."""
    d2 = date(2026, 11, 26)
    ep = AnchorOvernightExitV4(hold_minutes=30, deep_gap_exit_pct=-5.0)
    ep.on_day_open(d2, execution_mode="pessimistic")

    def _pos(sym: str) -> Position:
        return Position(
            sym,
            100,
            50_000.0,
            50_000.0,
            entry_dt=datetime(2026, 11, 25, 15, 30, 0),
            strategy_id="anchor_overnight",
        )

    # Deep gap -6.0% at the 09:00 bar -> immediate KRX_OPEN_GAP_EXIT at open.
    sig_deep = ep.evaluate_exit(
        _pos("035420"),
        bar=MinuteBar(
            "035420", datetime(2026, 11, 26, 9, 0), 47_000.0, 47_200.0, 46_800.0, 47_100.0, 100
        ),
    )
    assert sig_deep is not None and sig_deep.reason == "KRX_OPEN_GAP_EXIT"
    assert sig_deep.target_price == 47_100.0

    # Shallow gap -1.6%: held at 09:00, exits at the 09:30 bar close.
    p_shallow = _pos("005930")
    assert (
        ep.evaluate_exit(
            p_shallow,
            bar=MinuteBar(
                "005930",
                datetime(2026, 11, 26, 9, 0),
                49_200.0,
                49_500.0,
                49_000.0,
                49_300.0,
                100,
            ),
        )
        is None
    )
    sig_hold = ep.evaluate_exit(
        p_shallow,
        bar=MinuteBar(
            "005930",
            datetime(2026, 11, 26, 9, 30),
            49_800.0,
            50_100.0,
            49_700.0,
            50_000.0,
            100,
        ),
    )
    assert sig_hold is not None and sig_hold.reason == "KRX_OPEN_GAP_NEG_HOLD_EXIT"

    # Live planned actions mirror the tier: deep gap fires at the open pulse.
    p_live = _pos("000660")
    ep.note_regular_open_price("000660", datetime(2026, 11, 26, 9, 0), 47_000.0)
    acts = ep.planned_live_exit_actions({"000660": p_live}, datetime(2026, 11, 26, 9, 0))
    assert len(acts) == 1 and acts[0][0].reason == "KRX_OPEN_GAP_EXIT"


def test_sell_partial_fill_reopens_exit_policy_but_keeps_pending_sell() -> None:
    """P0-3: SELL PARTIALLY_FILLED re-opens the exit policy (next pulse
    re-signals the residual) while `_pending_sell_symbols` is retained so
    no duplicate order is submitted against the live remainder."""
    args = argparse.Namespace(strategy="anchor_overnight", capital=10_000_000.0, slots=2)
    strat = build_v4_strategies(args, "pessimistic")[0]
    strat.on_day_open(date(2026, 11, 26), session=SessionSchedule(date(2026, 11, 26)))
    ep = strat.exit_policy
    assert isinstance(ep, AnchorOvernightExitV4)
    pos = Position(
        "005930",
        40,
        48_000.0,
        49_000.0,
        entry_dt=datetime(2026, 11, 25, 15, 30, 0),
        strategy_id="anchor_overnight",
        metadata={"is_nxt_eligible": True},
    )
    t_open = datetime(2026, 11, 26, 9, 0, 0)
    ep.note_regular_open_price("005930", t_open, 49_000.0)  # gap>=0 vs avg 48,000
    acts = ep.planned_live_exit_actions({"005930": pos}, t_open)
    assert len(acts) == 1
    strat._pending_sell_symbols.add("005930")

    strat.handle_order_event(
        OrderEvent(
            "sell_1",
            "005930",
            OrderSide.SELL,
            OrderStatus.PARTIALLY_FILLED,
            filled_quantity=60,
            unfilled_quantity=40,
            dt=t_open,
        ),
        pos,
    )
    assert "005930" in strat._pending_sell_symbols  # live remainder protected
    assert "005930" not in ep._submitted  # policy re-opened for residual re-signal
    # Once the pending order clears, the next pulse re-signals the residual.
    strat._pending_sell_symbols.discard("005930")
    acts2 = ep.planned_live_exit_actions({"005930": pos}, datetime(2026, 11, 26, 9, 1))
    assert len(acts2) == 1 and acts2[0][0].reason == "KRX_OPEN_GAP_EXIT"


def test_reconcile_restores_avg_price_and_flags_missing_entry_dt(tmp_path: Path, caplog) -> None:
    """P1-4: ledger avg_price is restored onto the broker position only when
    quantities match; qty mismatch keeps the broker value (with warning),
    and a ledger row without entry_dt logs an ERROR."""
    import logging

    store = JsonPositionStore(tmp_path / "ledger.json")
    t_prev = datetime(2026, 11, 25, 15, 30, 0)
    saved = Position(
        "005930", 100, 50_000.0, 50_100.0, entry_dt=t_prev, strategy_id="anchor_overnight"
    )
    store.upsert(saved)

    # qty match: ledger avg (50,000) replaces the contaminated broker avg (52,000)
    broker_pos = Position(
        "005930", 100, 52_000.0, 51_000.0, entry_dt=datetime(2026, 11, 26, 7, 55, 0)
    )
    store.reconcile_with_broker_positions({"005930": broker_pos})
    assert broker_pos.avg_price == 50_000.0
    assert broker_pos.entry_dt == t_prev

    # qty mismatch: broker avg kept, warning logged
    store2 = JsonPositionStore(tmp_path / "ledger2.json")
    store2.upsert(saved)
    mismatched = Position(
        "005930", 80, 52_000.0, 51_000.0, entry_dt=datetime(2026, 11, 26, 7, 55, 0)
    )
    with caplog.at_level(logging.WARNING, logger="v4.position_store"):
        store2.reconcile_with_broker_positions({"005930": mismatched})
    assert mismatched.avg_price == 52_000.0
    assert "Ledger qty mismatch" in caplog.text

    # ledger row without entry_dt: ERROR logged, carried classification unsafe
    store3 = JsonPositionStore(tmp_path / "ledger3.json")
    no_dt = Position(
        "000660", 10, 100_000.0, 100_000.0, entry_dt=None, strategy_id="anchor_overnight"
    )
    store3.upsert(no_dt)
    broker3 = Position(
        "000660", 10, 101_000.0, 100_500.0, entry_dt=datetime(2026, 11, 26, 7, 55, 0)
    )
    caplog.clear()
    with caplog.at_level(logging.ERROR, logger="v4.position_store"):
        store3.reconcile_with_broker_positions({"000660": broker3})
    assert "has no entry_dt" in caplog.text


def test_tick_path_gap_exit_submit_failure_retries_on_next_pulse() -> None:
    """P0-3: a tick-path gap exit whose submission fails must roll the live
    exit back (attempt counted, failure time stamped) so the next minute
    pulse re-signals it instead of stranding the position."""
    from types import SimpleNamespace

    from v4.event_handlers import handle_tick

    d2 = date(2026, 11, 26)
    args = argparse.Namespace(
        strategy="anchor_overnight", capital=10_000_000.0, slots=2, anchor_hold_minutes=30
    )
    strat = build_v4_strategies(args, "pessimistic")[0]
    strat.on_day_open(d2, session=SessionSchedule(d2, market_open_time=time(9, 0)))
    exit_policy = strat.exit_policy
    assert isinstance(exit_policy, AnchorOvernightExitV4)
    pos = Position(
        "005930",
        100,
        50_000.0,
        50_000.0,
        entry_dt=datetime(2026, 11, 25, 15, 30, 0),
        strategy_id="anchor_overnight",
        metadata={"is_nxt_eligible": True},
    )
    t_tick = datetime(2026, 11, 26, 9, 0, 3)
    exit_policy.note_regular_open_price("005930", t_tick, 51_000.0)  # gap>=0 vs avg 50,000

    async def _reject_submit(*_args, **_kwargs):
        return None  # simulates executor/broker submission failure

    async def _noop(*_args, **_kwargs):
        return None

    async def _cancel_noop(*_args, **_kwargs):
        return False

    runner = SimpleNamespace(
        clock=SimpleNamespace(sync_time=lambda _dt: None, now=lambda: t_tick),
        broker=SimpleNamespace(on_tick=lambda _t: None, get_position=lambda _s: pos),
        strategy=strat,
        _market_open_time=time(9, 0),
        executor=SimpleNamespace(
            drain_order_events=_noop,
            submit_exit_order=_reject_submit,
            cancel_pending_sells_for_transition=_cancel_noop,
        ),
    )
    tick = TickEvent(
        "005930",
        t_tick,
        price=51_000.0,
        volume=100,
        day_open=51_000.0,
        krx_day_open=51_000.0,
        krx_day_low=51_000.0,
        tr_id="H0STCNT0",
    )
    _run(handle_tick(runner, tick))  # type: ignore[arg-type]

    # Rollback fired: the symbol is no longer marked submitted, the failure
    # timestamp is recorded for the rapid/backoff retry policy, and the
    # next pulse re-signals the gap exit.
    assert "005930" not in exit_policy._submitted
    assert exit_policy._last_failed_at.get("005930") == t_tick
    acts = exit_policy.planned_live_exit_actions({"005930": pos}, datetime(2026, 11, 26, 9, 1))
    assert len(acts) == 1 and acts[0][0].reason == "KRX_OPEN_GAP_EXIT"


def test_unified_default_hold_zero_and_auction_parity() -> None:
    """CRITICAL-1 & Step 1: anchor_overnight and combined share hold_minutes=0 / deep_gap=None defaults."""
    for profile in ("anchor_overnight", "combined"):
        strats = build_v4_strategies(
            argparse.Namespace(strategy=profile, capital=10_000_000.0, slots=2), "pessimistic"
        )
        anchor = next(s for s in strats if s.strategy_id == "anchor_overnight")
        ep = anchor.exit_policy
        assert isinstance(ep, AnchorOvernightExitV4)
        assert ep.hold_minutes == 0
        assert ep.deep_gap_exit_pct is None

    d2 = date(2026, 11, 26)
    pos = Position(
        "005930",
        100,
        50_000.0,
        50_000.0,
        entry_dt=datetime(2026, 11, 25, 15, 30, 0),
        strategy_id="anchor_overnight",
    )
    ep0 = AnchorOvernightExitV4(hold_minutes=0, deep_gap_exit_pct=None)
    ep0.on_day_open(d2, execution_mode="pessimistic")
    sig_dn = ep0.evaluate_exit(
        pos, bar=MinuteBar("005930", datetime(2026, 11, 26, 9, 0), 49_000.0, 49_300.0, 48_900.0, 49_200.0, 100)
    )
    assert sig_dn is not None
    assert sig_dn.reason == "KRX_OPEN_AUCTION_RESERVE_EXIT"
    assert sig_dn.is_auction is True and sig_dn.target_price == 49_000.0

    ep30 = AnchorOvernightExitV4(hold_minutes=30, deep_gap_exit_pct=-5.0)
    ep30.on_day_open(d2, execution_mode="pessimistic")
    assert ep30.planned_live_exit_actions({"005930": pos}, datetime(2026, 11, 26, 8, 55)) == []
    sig_up = ep30.evaluate_exit(
        pos, bar=MinuteBar("005930", datetime(2026, 11, 26, 9, 0), 50_500.0, 50_800.0, 50_400.0, 50_700.0, 100)
    )
    assert sig_up is not None and sig_up.reason == "KRX_OPEN_GAP_EXIT"
    assert sig_up.is_auction is False and sig_up.target_price == 50_700.0


def test_tick_path_guards_against_duplicate_submission() -> None:
    """CRITICAL-2: evaluate_exit tick path honors _planned_action_due and sets _submitted."""
    ep = AnchorOvernightExitV4(hold_minutes=0)
    ep.on_day_open(date(2026, 11, 26), execution_mode="pessimistic")
    pos = Position(
        "005930",
        10,
        50_000.0,
        50_000.0,
        entry_dt=datetime(2026, 11, 25, 15, 30, 0),
        strategy_id="anchor_overnight",
    )
    tick = TickEvent(
        "005930",
        datetime(2026, 11, 26, 9, 0, 2),
        price=50_500.0,
        volume=10,
        day_open=50_500.0,
        krx_day_open=50_500.0,
        tr_id="H0STCNT0",
    )
    sig1 = ep.evaluate_exit(pos, tick=tick)
    sig2 = ep.evaluate_exit(pos, tick=tick)
    assert sig1 is not None and sig1.reason == "KRX_OPEN_AUCTION_RESERVE_EXIT" and sig1.is_auction is True
    assert "005930" in ep._submitted
    assert sig2 is None


def test_pulse_resolves_krx_open_before_exit_and_retries_0900_subseconds() -> None:
    """CRITICAL-2: 09:00 <10s retries when J open is None; 09:01 resolves open before exit check."""
    from types import SimpleNamespace

    from v4.event_handlers import handle_minute_pulse

    d2 = date(2026, 11, 26)
    args = argparse.Namespace(
        strategy="anchor_overnight", capital=10_000_000.0, slots=2, anchor_hold_minutes=30
    )
    strat = build_v4_strategies(args, "pessimistic")[0]
    strat.on_day_open(d2, session=SessionSchedule(d2, market_open_time=time(9, 0)))
    broker = BacktestBrokerAdapter(initial_capital=10_000_000.0, execution_mode="pessimistic")
    broker.positions["005930"] = Position(
        "005930",
        10,
        50_000.0,
        50_500.0,
        entry_dt=datetime(2026, 11, 25, 15, 30, 0),
        strategy_id="anchor_overnight",
        metadata={"is_nxt_eligible": True},
    )
    broker.latest_prices["005930"] = 50_500.0

    responses = iter([None, 50_500.0])

    cond = SimpleNamespace(
        scan=list,
        on_tick=lambda _t: None,
        get_krx_open_price=lambda _sym, _dt: asyncio.sleep(0, result=next(responses)),
    )

    class _Mdata:
        async def get_daily_close(self, sym: str, d: date):
            return None

        async def get_symbol_features(self, d: date):
            return {}

    runner = UnifiedTradingRunner(
        strat,
        SimpleNamespace(now=lambda: datetime(2026, 11, 26, 9, 0, 1), sync_time=lambda _dt: None),
        _Mdata(),
        cond,
        SimpleNamespace(
            start=lambda: None,
            stop=lambda: None,
            subscribe=lambda _s: None,
            unsubscribe=lambda _s: None,
            active_symbols=set,
        ),
        ScopedBrokerAdapter(broker, strat.strategy_id, drive_mtm=True),
        DailyRiskGuard(max_daily_loss=10_000_000.0, max_consecutive_losses=999),
        is_live_tick_driven=True,
    )
    runner._market_open_time = time(9, 0)
    _run(handle_minute_pulse(runner, MinutePulseEvent(datetime(2026, 11, 26, 9, 0, 1))))
    assert "005930" not in runner._krx_open_attempts
    _run(handle_minute_pulse(runner, MinutePulseEvent(datetime(2026, 11, 26, 9, 0, 5))))
    trades = broker.get_completed_trades()
    assert len(trades) == 1 and trades[0].exit_reason == "KRX_OPEN_GAP_EXIT"


def test_screener_prefers_un_turnover_and_pro_rata_scales_alloc_frac() -> None:
    """CRITICAL-4 & MODERATE-1: UN consolidated turnover drives rerank; total notional is capped."""
    from types import SimpleNamespace

    class _FakeClient:
        def get_volume_rank(self, *_args, **_kwargs):
            return [
                {"mksc_shrn_iscd": "005930", "hts_kor_isnm": "삼성전자", "acml_tr_pbmn": "300000000000", "stck_prpr": "50000"},
                {"mksc_shrn_iscd": "000660", "hts_kor_isnm": "SK하이닉스", "acml_tr_pbmn": "200000000000", "stck_prpr": "100000"},
            ]

        def get_current_price(self, sym: str, market: str = "J"):
            j_to = "120000000000" if sym == "005930" else "180000000000"
            return {
                "stck_oprc": "49000",
                "stck_hgpr": "51000",
                "stck_lwpr": "48500",
                "stck_prpr": "50500",
                "stck_sdpr": "48000",
                "acml_tr_pbmn": j_to,
            }

        def get_daily_bars(self, sym: str, days: int = 90, market: str = "J"):
            return [{"stck_bsop_date": "20261125", "stck_hgpr": "50000"}]

    md = SimpleNamespace(
        venue=KisVenueResolver(nxt_symbols={"005930", "000660"}),
        get_symbol_features=lambda _d: asyncio.sleep(0, result={}),
    )
    screener = KisScreenerAdapter(_FakeClient(), md)  # type: ignore[arg-type]
    cands = _run(screener.scan_universe(as_of=datetime(2026, 11, 26, 15, 20), max_candidates=2))
    assert [c.symbol for c in cands] == ["005930", "000660"]
    assert cands[0].turnover == 300_000_000_000.0

    strats = build_v4_strategies(
        argparse.Namespace(strategy="anchor_overnight", capital=10_000_000.0, slots=2), "pessimistic"
    )
    strat = strats[0]
    dt = datetime(2026, 11, 26, 15, 20)
    strat.on_day_open(dt.date(), session=SessionSchedule(dt.date()))
    c1 = ScreenerCandidate(
        "005930", as_of=dt, turnover=300e9, turnover_rank=1, day_open=100_000.0,
        day_high=106_000.0, day_low=99_500.0, current_price=105_800.0, prev_close=98_000.0,
        change_pct=7.96, body_ret=5.8, upper_shadow=0.03, ratio_60d=1.01, is_nxt_eligible=True,
    )
    c2 = ScreenerCandidate(
        "000660", as_of=dt, turnover=250e9, turnover_rank=2, day_open=100_000.0,
        day_high=106_000.0, day_low=99_500.0, current_price=105_700.0, prev_close=98_000.0,
        change_pct=7.86, body_ret=5.7, upper_shadow=0.04, ratio_60d=1.02, is_nxt_eligible=True,
    )
    planned = strat.plan_screener_entries([c1, c2], dt)
    assert len(planned) == 2
    total_order_notional = sum(sig.target_notional for _, sig in planned)
    assert total_order_notional <= strat.effective_capital + 1e-6


def test_csat_1630_session_and_closing_window_shift() -> None:
    """MODERATE-4: CSAT 10:00~16:30 close is reflected in calendar, loader, scanner, and entry."""
    from v4.adapters.backtest.parquet_loader import _resolve_session_bounds
    from v4.adapters.kis.market_data import LATE_OPEN_CALENDAR
    from v4.strategy.anchor_entry import AnchorCloseEntryV4
    from v4.strategy.anchor_scanner import AnchorOvernightScannerV4

    assert LATE_OPEN_CALENDAR[date(2025, 11, 13)] == (time(10, 0), time(16, 30))
    assert LATE_OPEN_CALENDAR[date(2026, 11, 19)] == (time(10, 0), time(16, 30))
    assert LATE_OPEN_CALENDAR[date(2026, 1, 2)] == (time(10, 0), time(15, 30))

    m_open, m_close = _resolve_session_bounds([time(10, 0), time(15, 30), time(16, 30)], None)
    assert (m_open, m_close) == (time(10, 0), time(16, 30))

    scanner = AnchorOvernightScannerV4()
    entry = AnchorCloseEntryV4()
    scanner.on_day_open(date(2026, 11, 19), market_close_time=time(16, 30))
    entry.on_day_open(date(2026, 11, 19), market_close_time=time(16, 30))
    assert (scanner.start_time, scanner.end_time) == (time(16, 20), time(16, 29))
    assert (entry.start_time, entry.end_time) == (time(16, 20), time(16, 29))
