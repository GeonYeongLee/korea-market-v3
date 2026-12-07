"""
Unified Spot + Futures Engine Plugin, KR/US Futures Pluginability,
ParquetReplayFeed Backtest-vs-Live Parity, and AST Isolation Tests.
"""
from __future__ import annotations

import ast
import asyncio
from datetime import date, datetime, time, timezone
from pathlib import Path
from typing import Dict, List, Optional, Tuple
from zoneinfo import ZoneInfo

import numpy as np
import pandas as pd
import pytest

from audit.nq_verifier import _build_synthetic_cme_df
from v4.adapters.backtest.broker import BacktestBrokerAdapter
from v4.adapters.mock_futures import MockFuturesBrokerAdapter
from v4.adapters.replay_futures import ParquetReplayFeed
from v4.engine_plugin import (
    FuturesEnginePlugin,
    ITradingEnginePlugin,
    MarketKind,
    MultiEngineOrchestrator,
    SpotEnginePlugin,
)
from v4.interfaces import (
    IClock,
    IConditionSearchPort,
    IMarketDataPort,
    IRealtimeFeedPort,
)
from v4.market_rules import KrxEquityMarketRules
from v4.models import (
    BarCloseEvent,
    ConditionCandidate,
    IntradaySnapshot,
    MarketEvent,
    MinuteBar,
    MinutePulseEvent,
    SessionSchedule,
    SymbolFeatures,
)
from v4.nq.backtester import run_nq_backtest
from v4.nq.data_loader import BarFeatureSnapshot
from v4.nq.factory import build_futures_plugin, build_replay_futures_plugin
from v4.nq.models import (
    FuturesContractSpec,
    NqQuadConfig,
    krx_kospi200_spec,
    krx_stock_future_spec,
)
from v4.nq.ports import IFuturesFeatureTracker, IFuturesStrategy
from v4.nq.strategies.base import EngineSignal, INqEngine
from v4.nq.strategies.quad_alpha import NqQuadAlphaStrategy
from v4.portfolio_coordinator import PortfolioCoordinator, ScopedBrokerAdapter
from v4.risk import DailyRiskGuard
from v4.runner import UnifiedTradingRunner
from v4.strategy.anchor_entry import AnchorCloseEntryV4
from v4.strategy.anchor_exit import AnchorOvernightExitV4
from v4.strategy.anchor_scanner import AnchorOvernightScannerV4
from v4.strategy.composite import CompositeStrategyV4

REPO_ROOT = Path(__file__).resolve().parents[1]


class _SimSpotClock(IClock):
    def __init__(self, init_dt: datetime) -> None:
        self._now = init_dt

    def now(self) -> datetime:
        return self._now

    def sync_time(self, dt: datetime) -> None:
        self._now = dt

    async def sleep(self, seconds: float) -> None:
        return None


class _SimSpotMarketData(IMarketDataPort):
    async def get_session_schedule(self, d: date) -> SessionSchedule:
        return SessionSchedule(trade_date=d, market_open_time=time(9, 0), market_close_time=time(15, 30))

    async def get_symbol_features(self, d: date) -> Dict[str, SymbolFeatures]:
        return {
            "005930": SymbolFeatures(
                symbol="005930",
                prior_atr20_pct=0.025,
                prior_adto20=100_000_000_000.0,
                prev_close=50_000.0,
                is_nxt_eligible=True,
                prev_60d_high=50_000.0,
            )
        }

    async def get_prev_closes(self, d: date) -> Dict[str, float]:
        return {"005930": 50_000.0}


class _DummyCond(IConditionSearchPort):
    async def poll_candidates(self, as_of: datetime, seq: str = "0") -> List[ConditionCandidate]:
        return []

    async def get_intraday_snapshot(self, symbol: str, as_of: datetime) -> Optional[IntradaySnapshot]:
        return None

    async def get_recent_minute_bars(self, symbol: str, as_of: datetime, limit: int = 30) -> List[MinuteBar]:
        return []


class _SimSpotFeed(IRealtimeFeedPort):
    def __init__(self, events: List[MarketEvent]) -> None:
        self._events = list(events)
        self._subs: List[str] = []
        self.stop_requested: bool = False

    async def start(self) -> None:
        self.stop_requested = False

    async def stop(self) -> None:
        return None

    def request_stop(self) -> None:
        self.stop_requested = True

    async def subscribe(self, symbol: str, is_nxt: Optional[bool] = None) -> bool:
        if symbol not in self._subs:
            self._subs.append(symbol)
        return True

    async def unsubscribe(self, symbol: str) -> None:
        self._subs = [s for s in self._subs if s != symbol]

    def active_symbols(self) -> List[str]:
        return list(self._subs)

    async def stream_events(self, start_date: Optional[date] = None, end_date: Optional[date] = None):
        for ev in self._events:
            if self.stop_requested:
                break
            yield ev


def test_unified_spot_and_futures_plugins_and_orchestrator() -> None:
    d1 = date(2026, 11, 25)
    clock = _SimSpotClock(datetime(2026, 11, 25, 9, 0, 0))
    spot_broker = BacktestBrokerAdapter(initial_capital=10_000_000.0)
    spot_feed = _SimSpotFeed([
        MinutePulseEvent(dt=datetime(2026, 11, 25, 9, 1, 0)),
        MinutePulseEvent(dt=datetime(2026, 11, 25, 15, 29, 0)),
    ])
    anchor_strat = CompositeStrategyV4(
        scanner=AnchorOvernightScannerV4(max_universe_size=2),
        entry=AnchorCloseEntryV4(),
        exit_policy=AnchorOvernightExitV4(),
        total_capital=10_000_000.0,
        allow_overnight=True,
        enable_premarket=True,
        strategy_id="anchor_overnight",
        name="AnchorOvernightTest",
        market_rules=KrxEquityMarketRules(),
    )
    spot_runner = UnifiedTradingRunner(
        strategy=anchor_strat,
        clock=clock,
        market_data=_SimSpotMarketData(),
        condition_search=_DummyCond(),
        feed=spot_feed,
        broker=spot_broker,
        risk_guard=DailyRiskGuard(max_daily_loss=500_000.0),
    )
    spot_plugin = SpotEnginePlugin(
        spot_runner,
        market_region="KR",
        asset_class="KR_EQUITY",
        symbols=("005930",),
    )
    assert isinstance(spot_plugin, ITradingEnginePlugin)
    assert spot_plugin.descriptor.market_kind == MarketKind.SPOT
    assert spot_plugin.descriptor.plugin_id == "anchor_overnight"
    assert spot_plugin.descriptor.asset_class == "KR_EQUITY"

    # Also verify SpotEnginePlugin wrapping PortfolioCoordinator cleanly
    coord_feed = _SimSpotFeed([MinutePulseEvent(dt=datetime(2026, 11, 25, 9, 1, 0))])
    coord_broker = BacktestBrokerAdapter(initial_capital=10_000_000.0)
    coord = PortfolioCoordinator(
        feed=coord_feed,
        broker=coord_broker,
        runners=[
            UnifiedTradingRunner(
                strategy=anchor_strat,
                clock=clock,
                market_data=_SimSpotMarketData(),
                condition_search=_DummyCond(),
                feed=coord_feed,
                broker=ScopedBrokerAdapter(coord_broker, "anchor_overnight", drive_mtm=True),
                risk_guard=DailyRiskGuard(max_daily_loss=500_000.0),
            )
        ],
    )
    coord_plugin = SpotEnginePlugin(coord, plugin_id="kr_spot_coord")
    assert coord_plugin.descriptor.market_kind == MarketKind.SPOT

    df = _build_synthetic_cme_df(num_days=40)
    cfg = NqQuadConfig.from_profile("dual_core")
    fut_plugin = build_replay_futures_plugin(df, config=cfg, plugin_id="us_nq_dual_core")
    assert isinstance(fut_plugin, ITradingEnginePlugin)
    assert fut_plugin.descriptor.market_kind == MarketKind.FUTURES
    assert fut_plugin.descriptor.market_region == "US"
    assert fut_plugin.descriptor.asset_class == "US_FUTURE"

    orch = MultiEngineOrchestrator([spot_plugin, fut_plugin])
    with pytest.raises(ValueError):
        orch.register(build_replay_futures_plugin(df, config=cfg, plugin_id="us_nq_dual_core"))

    descs = orch.list_descriptors()
    assert {d.market_kind for d in descs} == {MarketKind.SPOT, MarketKind.FUTURES}

    summaries = asyncio.run(orch.run_all())
    assert set(summaries.keys()) == {"anchor_overnight", "us_nq_dual_core"}
    assert summaries["anchor_overnight"].market_kind == MarketKind.SPOT
    assert summaries["us_nq_dual_core"].market_kind == MarketKind.FUTURES
    assert summaries["us_nq_dual_core"].trade_count > 0

    coord_sum = asyncio.run(coord_plugin.run(start_date=d1, end_date=d1))
    assert coord_sum.plugin_id == "kr_spot_coord"

    # Verify request_stop_all and emergency_stop_all propagate cleanly
    orch.request_stop_all()
    assert spot_feed.stop_requested is True
    assert fut_plugin.runner.feed._stop_requested is True
    asyncio.run(orch.emergency_stop_all("TEST_EMERGENCY_STOP"))


def test_korean_stock_and_index_futures_plugins() -> None:
    kst = ZoneInfo("Asia/Seoul")

    class _SimpleKrSnap:
        def __init__(self, dt_kst: datetime, close: float) -> None:
            self.cme_date = dt_kst.strftime("%Y-%m-%d")
            self.time_str = dt_kst.strftime("%H:%M")
            self.close = close

    class _SimpleKrTracker(IFuturesFeatureTracker):
        def update(self, dt: datetime, open_: float, high: float, low: float, close: float, volume: float):
            dt_kst = dt.astimezone(kst) if dt.tzinfo is not None else dt.replace(tzinfo=kst)
            return _SimpleKrSnap(dt_kst, close)

    class _SimpleKrBreakoutStrategy(IFuturesStrategy):
        name = "kr_futures_breakout_v1"

        def __init__(self, *, sl_dist: float, tp_dist: float, risk_usd: float, max_equiv: int) -> None:
            self._sl_dist = sl_dist
            self._tp_dist = tp_dist
            self._risk = risk_usd
            self._max_eq = max_equiv
            self._fired_dates: set[str] = set()

        @property
        def engines(self):
            return []

        def evaluate_bar(self, snap, daily_counts, bars_since_exit, daily_pnl, has_open_position):
            if has_open_position or snap.cme_date in self._fired_dates:
                return None
            if snap.time_str == "09:10":
                self._fired_dates.add(snap.cme_date)
                return EngineSignal(
                    engine="KR_ORB_10M",
                    direction=1,
                    sl_dist=self._sl_dist,
                    tp_dist=self._tp_dist,
                    max_hold=30,
                    eod_time="15:20",
                    allow_overnight=False,
                    decay_start=None,
                    decay_floor=1.0,
                    risk_usd=self._risk,
                    max_mnq_equiv=self._max_eq,
                )
            return None

    # 1) Single-stock KR future (005930F): micro_root=None, tick_size=10.0 KRW, multiplier=10.0
    spec_sf: FuturesContractSpec = krx_stock_future_spec("005930F", tick_size=10.0, multiplier=10.0)
    idx_sf = pd.date_range("2026-11-25 09:00", periods=45, freq="1min", tz=kst)
    closes_sf = [50_000.0 + (i * 20.0 if i < 20 else i * 80.0) for i in range(len(idx_sf))]
    df_sf = pd.DataFrame(
        {
            "open": closes_sf,
            "high": [c + 20.0 for c in closes_sf],
            "low": [c - 10.0 for c in closes_sf],
            "close": closes_sf,
            "volume": [500] * len(idx_sf),
        },
        index=idx_sf,
    )
    plugin_sf = build_replay_futures_plugin(
        df_sf,
        config=NqQuadConfig(initial_capital=50_000_000.0, daily_loss_limit_usd=5_000_000.0, min_mnq_equiv=1),
        strategy=_SimpleKrBreakoutStrategy(sl_dist=200.0, tp_dist=400.0, risk_usd=10_000.0, max_equiv=5),
        tracker=_SimpleKrTracker(),
        contract_spec=spec_sf,
        slippage_mult=1.0,
    )
    assert plugin_sf.descriptor.market_region == "KR"
    assert plugin_sf.descriptor.asset_class == "KR_FUTURE"
    assert len(plugin_sf.descriptor.symbols) == 1  # single-leg only (no micro leg)
    sum_sf = asyncio.run(plugin_sf.run())
    assert sum_sf.trade_count == 1
    tr_sf = sum_sf.trades[0]
    assert tr_sf.symbol.startswith("005930F")
    assert tr_sf.entry_price % 10.0 == 0.0
    assert tr_sf.exit_price % 10.0 == 0.0
    assert tr_sf.gross_pnl > 0.0 and sum_sf.total_net_pnl > 0.0

    # 2) KOSPI200 Index + Mini dual-leg KR future (101 + 105)
    spec_k200: FuturesContractSpec = krx_kospi200_spec()
    idx_k200 = pd.date_range("2026-11-25 09:00", periods=45, freq="1min", tz=kst)
    closes_k200 = [350.00 + (i * 0.05 if i < 20 else i * 0.25) for i in range(len(idx_k200))]
    df_k200 = pd.DataFrame(
        {
            "open": closes_k200,
            "high": [c + 0.10 for c in closes_k200],
            "low": [c - 0.05 for c in closes_k200],
            "close": closes_k200,
            "volume": [1000] * len(idx_k200),
        },
        index=idx_k200,
    )
    plugin_k200 = build_replay_futures_plugin(
        df_k200,
        config=NqQuadConfig(initial_capital=100_000_000.0, daily_loss_limit_usd=10_000_000.0, min_mnq_equiv=1),
        strategy=_SimpleKrBreakoutStrategy(sl_dist=1.0, tp_dist=2.0, risk_usd=400_000.0, max_equiv=7),
        tracker=_SimpleKrTracker(),
        contract_spec=spec_k200,
        slippage_mult=1.0,
    )
    assert plugin_k200.descriptor.market_region == "KR"
    assert len(plugin_k200.descriptor.symbols) == 2
    sum_k200 = asyncio.run(plugin_k200.run())
    assert sum_k200.trade_count >= 1
    for tr in sum_k200.trades:
        assert abs(round(tr.entry_price / 0.05) * 0.05 - tr.entry_price) < 1e-6
        assert tr.gross_pnl > 0.0


def _to_et_instant(dt: datetime) -> datetime:
    et = ZoneInfo("US/Eastern")
    if dt.tzinfo is None:
        return dt.replace(tzinfo=timezone.utc).astimezone(et)
    return dt.astimezone(et)


def test_backtest_vs_event_replay_entry_parity() -> None:
    df = _build_synthetic_cme_df(num_days=40)
    cfg = NqQuadConfig.from_profile("dual_core")
    bt_res = run_nq_backtest(df, config=cfg, execution_mode="pessimistic")
    assert bt_res.total_trades > 0

    replay_plugin = build_replay_futures_plugin(df, config=cfg)
    ev_summary = asyncio.run(replay_plugin.run())
    assert ev_summary.trade_count > 0

    # Group multi-leg TradeRecords (`NQ` + `MNQ`) by entry_dt to match NqTrade entries
    grouped: Dict[datetime, List[object]] = {}
    for tr in ev_summary.trades:
        grouped.setdefault(_to_et_instant(tr.entry_dt), []).append(tr)

    bt_entries = [
        (
            _to_et_instant(t.entry_dt),
            t.direction,
            t.total_mnq_equiv,
            t.entry_price,
        )
        for t in bt_res.trades
    ]
    ev_entries: List[Tuple[datetime, int, int, float]] = []
    for edt in sorted(grouped.keys()):
        legs = grouped[edt]
        d = 1 if getattr(legs[0], "side") == "LONG" else -1
        tot_equiv = sum((10 if "MNQ" not in getattr(l, "symbol").upper() else 1) * int(getattr(l, "quantity")) for l in legs)
        ep = float(getattr(legs[0], "entry_price"))
        ev_entries.append((edt, d, tot_equiv, ep))

    assert len(bt_entries) == len(ev_entries)
    for bt_e, ev_e in zip(bt_entries, ev_entries):
        assert bt_e[0] == ev_e[0]
        assert bt_e[1] == ev_e[1]
        assert bt_e[2] == ev_e[2]
        assert abs(bt_e[3] - ev_e[3]) < 1e-6


def test_custom_inq_engine_pluginability_backtest_and_live() -> None:
    class _CustomNoonImpulseEngine(INqEngine):
        name = "E5_NOON_TEST"
        enabled = True
        requires_cooldown = False
        max_daily_trades = 1

        def evaluate_vectorized(self, df: pd.DataFrame) -> Tuple[np.ndarray, np.ndarray]:
            t = df["time_str"].values
            atr = df["atr_5d"].values
            sig_l = (t == "12:00") & np.isfinite(atr) & (atr > 0.0)
            sig_s = np.zeros(len(df), dtype=bool)
            return sig_l, sig_s

        def evaluate_bar(self, snap: BarFeatureSnapshot) -> Optional[EngineSignal]:
            if snap.time_str == "12:00" and not np.isnan(snap.atr_5d) and snap.atr_5d > 0.0:
                return self.build_params_for_bar(snap, 1)
            return None

        def build_params_for_bar(self, snap: BarFeatureSnapshot, direction: int) -> EngineSignal:
            return EngineSignal(
                engine=self.name,
                direction=direction,
                sl_dist=20.0,
                tp_dist=25.0,
                max_hold=45,
                eod_time="14:45",
                allow_overnight=False,
                decay_start=None,
                decay_floor=1.0,
                risk_usd=400.0,
                max_mnq_equiv=4,
            )

    df = _build_synthetic_cme_df(num_days=25)
    cfg = NqQuadConfig.from_profile("dual_core")
    custom_eng = _CustomNoonImpulseEngine()
    strat_bt = NqQuadAlphaStrategy(cfg, engines=[custom_eng], name="custom_e5_strat")
    strat_live = NqQuadAlphaStrategy(cfg, engines=[custom_eng], name="custom_e5_strat")

    bt_res = run_nq_backtest(df, config=cfg, strategy=strat_bt)
    assert bt_res.total_trades > 0
    assert all(t.engine == "E5_NOON_TEST" for t in bt_res.trades)

    replay_plugin = build_replay_futures_plugin(df, config=cfg, strategy=strat_live)
    ev_summary = asyncio.run(replay_plugin.run())
    assert ev_summary.trade_count == bt_res.total_trades
    for bt_t, ev_t in zip(bt_res.trades, ev_summary.trades):
        assert _to_et_instant(bt_t.entry_dt) == _to_et_instant(ev_t.entry_dt)
        assert abs(bt_t.entry_price - ev_t.entry_price) < 1e-6


def _collect_imports(py_path: Path) -> List[str]:
    tree = ast.parse(py_path.read_text(encoding="utf-8-sig"))
    mods: List[str] = []
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            for alias in node.names:
                mods.append(alias.name)
        elif isinstance(node, ast.ImportFrom) and node.module:
            mods.append(node.module)
    return mods


def test_architectural_isolation_invariants() -> None:
    # 1. Zero v4.adapters.ibkr imports in kis_futures / mock_futures
    for folder in (REPO_ROOT / "v4" / "adapters" / "kis_futures", REPO_ROOT / "v4" / "adapters" / "mock_futures"):
        for py in folder.rglob("*.py"):
            imps = _collect_imports(py)
            assert not any(m.startswith("v4.adapters.ibkr") for m in imps), f"Lateral IBKR import in {py}: {imps}"

    # 2. Zero v4.adapters.* imports in v4/nq/live_runner.py
    lr_imps = _collect_imports(REPO_ROOT / "v4" / "nq" / "live_runner.py")
    assert not any(m.startswith("v4.adapters") for m in lr_imps), f"Concrete adapter import in live_runner.py: {lr_imps}"

    # 3. Zero NQ/futures imports in Korea Spot modules (anchor_overnight track)
    spot_files = [
        REPO_ROOT / "v4" / "runner.py",
        *list((REPO_ROOT / "v4" / "strategy").rglob("*.py")),
        *list((REPO_ROOT / "v4" / "adapters" / "kis").rglob("*.py")),
        *list((REPO_ROOT / "v4" / "adapters" / "backtest").rglob("*.py")),
    ]
    forbidden = ("v4.nq", "v4.adapters.ibkr", "v4.adapters.kis_futures", "v4.adapters.mock_futures", "v4.adapters.replay_futures")
    for py in spot_files:
        imps = _collect_imports(py)
        assert not any(m.startswith(forbidden) for m in imps), f"Spot isolation violation in {py}: {imps}"


def test_parquet_replay_feed_warmup_and_end_date_partitioning() -> None:
    """Ensure warmup_bars_count and end_date never overlap or leak future bars."""
    et = ZoneInfo("US/Eastern")
    idx = pd.date_range("2026-11-23 09:30", periods=100, freq="1min", tz=et)
    idx = idx.append(pd.date_range("2026-11-24 09:30", periods=100, freq="1min", tz=et))
    df = pd.DataFrame(
        {
            "open": [21000.0] * len(idx),
            "high": [21001.0] * len(idx),
            "low": [20999.0] * len(idx),
            "close": [21000.5] * len(idx),
            "volume": [10] * len(idx),
        },
        index=idx,
    )

    async def _collect(feed: ParquetReplayFeed):
        warm = await feed.fetch_warmup_bars()
        live = [ev.bar async for ev in feed.stream_events()]
        return warm, live

    # 1) end_date without start_date + warmup_bars_count=50 -> zero overlap, bounded by end_date
    f1 = ParquetReplayFeed(df, end_date=date(2026, 11, 23), warmup_bars_count=50)
    w1, l1 = asyncio.run(_collect(f1))
    assert len(w1) == 50 and len(l1) == 50
    assert max(b.dt for b in w1) < min(b.dt for b in l1)
    assert all(b.dt.date() == date(2026, 11, 23) for b in w1 + l1)

    # 2) Fewer bounded bars than warmup_bars_count -> 0 live bars emitted
    f2 = ParquetReplayFeed(df, end_date=date(2026, 11, 23), warmup_bars_count=120)
    w2, l2 = asyncio.run(_collect(f2))
    assert len(w2) == 100 and len(l2) == 0

    # 3) Explicit stream_events(start_date=...) after start_date=None warmup=50 -> still zero overlap
    f3 = ParquetReplayFeed(df, warmup_bars_count=50)
    w3 = asyncio.run(f3.fetch_warmup_bars())
    async def _collect_range():
        return [ev.bar async for ev in f3.stream_events(start_date=date(2026, 11, 23), end_date=date(2026, 11, 24))]
    l3 = asyncio.run(_collect_range())
    assert len(w3) == 50 and len(l3) == 150
    assert max(b.dt for b in w3) < min(b.dt for b in l3)

